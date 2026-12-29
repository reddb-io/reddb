//! Multi-level failure domain model, layout validation, drain feasibility, and
//! strict fail-closed mirror placement (ADR 0089).
//!
//! This module is pure (no filesystem, clock, or network I/O) so cluster layout
//! admission, collection placement checks, drain safety, and strict spread
//! mirror selection are evaluated deterministically.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

pub const FAILURE_DOMAIN_KEY_REGION: &str = "region";
pub const FAILURE_DOMAIN_KEY_ZONE: &str = "zone";
pub const FAILURE_DOMAIN_KEY_RACK: &str = "rack";
pub const FAILURE_DOMAIN_KEY_HOST: &str = "host";
pub const FAILURE_DOMAIN_KEY_DISK: &str = "disk";

const MIN_HA_VOTER_COUNT: usize = 3;

const _: () = assert!(!FAILURE_DOMAIN_KEY_REGION.is_empty());
const _: () = assert!(!FAILURE_DOMAIN_KEY_ZONE.is_empty());
const _: () = assert!(!FAILURE_DOMAIN_KEY_RACK.is_empty());
const _: () = assert!(!FAILURE_DOMAIN_KEY_HOST.is_empty());
const _: () = assert!(!FAILURE_DOMAIN_KEY_DISK.is_empty());
const _: () = assert!(MIN_HA_VOTER_COUNT == 3);

/// Canonical failure-domain hierarchy levels plus custom lowercase ASCII keys.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpreadLevel {
    Region,
    Zone,
    Rack,
    Host,
    Disk,
    Custom(String),
}

impl SpreadLevel {
    pub fn parse(raw: &str) -> Result<Self, FailureDomainParseError> {
        let trimmed = raw.trim();
        if !is_valid_domain_key(trimmed) {
            return Err(FailureDomainParseError::InvalidKey {
                key: trimmed.to_owned(),
            });
        }
        Ok(match trimmed {
            FAILURE_DOMAIN_KEY_REGION => Self::Region,
            FAILURE_DOMAIN_KEY_ZONE => Self::Zone,
            FAILURE_DOMAIN_KEY_RACK => Self::Rack,
            FAILURE_DOMAIN_KEY_HOST => Self::Host,
            FAILURE_DOMAIN_KEY_DISK => Self::Disk,
            custom => Self::Custom(custom.to_owned()),
        })
    }

    pub fn as_key(&self) -> &str {
        match self {
            Self::Region => FAILURE_DOMAIN_KEY_REGION,
            Self::Zone => FAILURE_DOMAIN_KEY_ZONE,
            Self::Rack => FAILURE_DOMAIN_KEY_RACK,
            Self::Host => FAILURE_DOMAIN_KEY_HOST,
            Self::Disk => FAILURE_DOMAIN_KEY_DISK,
            Self::Custom(custom) => custom.as_str(),
        }
    }
}

impl fmt::Display for SpreadLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_key())
    }
}

/// Typed parse failure for member failure-domain specs and cluster env strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureDomainParseError {
    EmptySpec,
    EmptySegment,
    MissingEquals { entry: String },
    AmbiguousDelimiter { raw: String },
    InvalidNodeId { node_id: String },
    DuplicateNodeId { node_id: String },
    InvalidKey { key: String },
    InvalidValue { key: String, value: String },
    DuplicateKey { key: String },
    InvalidShorthand { spec: String },
}

impl fmt::Display for FailureDomainParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptySpec => write!(f, "failure domain spec is empty"),
            Self::EmptySegment => write!(f, "failure domain spec contains an empty segment"),
            Self::MissingEquals { entry } => {
                write!(f, "malformed failure domain entry {entry:?}: expected '='")
            }
            Self::AmbiguousDelimiter { raw } => write!(
                f,
                "ambiguous failure domain delimiter in {raw:?}: \
                 separate structured comma entries with ';'"
            ),
            Self::InvalidNodeId { node_id } => {
                write!(f, "invalid node_id {node_id:?} in failure domain map")
            }
            Self::DuplicateNodeId { node_id } => {
                write!(f, "duplicate node_id {node_id:?} in failure domain map")
            }
            Self::InvalidKey { key } => write!(
                f,
                "invalid failure domain key {key:?}: \
                 expected non-empty lowercase ASCII [a-z0-9_-]"
            ),
            Self::InvalidValue { key, value } => write!(
                f,
                "invalid failure domain value {value:?} for key {key:?}: \
                 expected non-empty [A-Za-z0-9._-]"
            ),
            Self::DuplicateKey { key } => {
                write!(f, "duplicate failure domain key {key:?}")
            }
            Self::InvalidShorthand { spec } => write!(
                f,
                "invalid shorthand failure domain {spec:?}: expected 'host' or 'host/disk'"
            ),
        }
    }
}

impl std::error::Error for FailureDomainParseError {}

/// Multi-level failure domain labels for a single cluster member.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureDomainMap {
    labels: BTreeMap<String, String>,
}

impl FailureDomainMap {
    /// Construct a validated [`FailureDomainMap`] from a raw label map.
    pub fn from_map(labels: BTreeMap<String, String>) -> Result<Self, FailureDomainParseError> {
        for (key, value) in &labels {
            if !is_valid_domain_key(key) {
                return Err(FailureDomainParseError::InvalidKey { key: key.clone() });
            }
            if !is_valid_domain_value(value) {
                return Err(FailureDomainParseError::InvalidValue {
                    key: key.clone(),
                    value: value.clone(),
                });
            }
        }
        Ok(Self { labels })
    }

    /// Parse a single member's failure-domain specification.
    ///
    /// Accepts either:
    /// - structured `key=value,key=value` or `key=value:key=value` (cannot mix `,` and `:`), or
    /// - backward-compatible shorthand `host` or `host/disk`.
    pub fn parse_member_spec(spec: &str) -> Result<Self, FailureDomainParseError> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err(FailureDomainParseError::EmptySpec);
        }
        let map = if trimmed.contains('=') {
            parse_member_spec_structured(trimmed)?
        } else {
            parse_member_spec_shorthand(trimmed)?
        };
        assert!(!map.labels.is_empty(), "invariant: parsed spec has labels");
        assert!(
            map.labels
                .iter()
                .all(|(k, v)| is_valid_domain_key(k) && is_valid_domain_value(v)),
            "invariant: parsed failure domain map contains only valid keys and values"
        );
        Ok(map)
    }

    /// Parse `REDDB_CLUSTER_FAILURE_DOMAINS` into per-node [`FailureDomainMap`]s.
    ///
    /// Grammar (strictly unambiguous, fail-closed):
    /// - Empty/whitespace-only input returns an empty map.
    /// - If `;` is present, entries are `;`-separated `node_id=member_spec` pairs
    ///   (supporting `region=r1,zone=z1;...`, `region=r1:zone=z1;...`, or `h1/d1;...`).
    /// - If `;` is absent, entries are `,`-separated `node_id=member_spec` pairs
    ///   where each `member_spec` is shorthand (`host` or `host/disk`) or colon-structured
    ///   (`region=r1:zone=z1`); mixing structured `key=value` with `,` without `;`
    ///   fails closed with [`FailureDomainParseError::AmbiguousDelimiter`].
    pub fn parse_cluster_env(raw: &str) -> Result<BTreeMap<String, Self>, FailureDomainParseError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(BTreeMap::new());
        }
        let entries: Vec<&str> = if trimmed.contains(';') {
            trimmed.split(';').collect()
        } else if trimmed.contains(',') {
            let segments: Vec<&str> = trimmed.split(',').collect();
            validate_comma_cluster_segments(trimmed, &segments)?;
            segments
        } else {
            vec![trimmed]
        };

        let mut parsed = BTreeMap::new();
        for entry in entries {
            let (node_id, domains) = parse_cluster_env_entry(entry)?;
            if parsed.contains_key(&node_id) {
                return Err(FailureDomainParseError::DuplicateNodeId { node_id });
            }
            parsed.insert(node_id, domains);
        }
        Ok(parsed)
    }

    pub fn region(&self) -> Option<&str> {
        self.get(FAILURE_DOMAIN_KEY_REGION)
    }

    pub fn zone(&self) -> Option<&str> {
        self.get(FAILURE_DOMAIN_KEY_ZONE)
    }

    pub fn rack(&self) -> Option<&str> {
        self.get(FAILURE_DOMAIN_KEY_RACK)
    }

    pub fn host(&self) -> Option<&str> {
        self.get(FAILURE_DOMAIN_KEY_HOST)
    }

    pub fn disk(&self) -> Option<&str> {
        self.get(FAILURE_DOMAIN_KEY_DISK)
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.labels.get(key).map(String::as_str)
    }

    pub fn domain_value(&self, spread_key: &str) -> Option<&str> {
        self.get(spread_key)
    }

    pub fn shares_domain(&self, other: &Self, spread_key: &str) -> bool {
        match (
            self.domain_value(spread_key),
            other.domain_value(spread_key),
        ) {
            (Some(left), Some(right)) => left == right,
            _ => false,
        }
    }

    pub fn as_map(&self) -> &BTreeMap<String, String> {
        &self.labels
    }

    pub fn into_map(self) -> BTreeMap<String, String> {
        self.labels
    }

    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }

    pub fn len(&self) -> usize {
        self.labels.len()
    }
}

fn is_valid_domain_key(key: &str) -> bool {
    !key.is_empty()
        && key.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
        })
}

fn is_valid_domain_value(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn is_valid_cluster_node_id(node_id: &str) -> bool {
    !node_id.is_empty()
        && !node_id.chars().any(|ch| {
            ch.is_whitespace() || ch.is_control() || matches!(ch, ',' | ';' | ':' | '=' | '/')
        })
}

fn parse_member_spec_structured(spec: &str) -> Result<FailureDomainMap, FailureDomainParseError> {
    if spec.contains(';') {
        return Err(FailureDomainParseError::AmbiguousDelimiter {
            raw: spec.to_owned(),
        });
    }
    let has_comma = spec.contains(',');
    let has_colon = spec.contains(':');
    if has_comma && has_colon {
        return Err(FailureDomainParseError::AmbiguousDelimiter {
            raw: spec.to_owned(),
        });
    }
    let delimiter = if has_comma { ',' } else { ':' };
    let mut labels = BTreeMap::new();
    for segment in spec.split(delimiter) {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            return Err(FailureDomainParseError::EmptySegment);
        }
        let Some((raw_key, raw_value)) = trimmed.split_once('=') else {
            return Err(FailureDomainParseError::MissingEquals {
                entry: trimmed.to_owned(),
            });
        };
        let key = raw_key.trim();
        let value = raw_value.trim();
        if !is_valid_domain_key(key) {
            return Err(FailureDomainParseError::InvalidKey {
                key: key.to_owned(),
            });
        }
        if !is_valid_domain_value(value) {
            return Err(FailureDomainParseError::InvalidValue {
                key: key.to_owned(),
                value: value.to_owned(),
            });
        }
        if labels.contains_key(key) {
            return Err(FailureDomainParseError::DuplicateKey {
                key: key.to_owned(),
            });
        }
        labels.insert(key.to_owned(), value.to_owned());
    }
    Ok(FailureDomainMap { labels })
}

fn parse_member_spec_shorthand(spec: &str) -> Result<FailureDomainMap, FailureDomainParseError> {
    let mut labels = BTreeMap::new();
    if let Some((raw_host, rest)) = spec.split_once('/') {
        if rest.contains('/') || raw_host.is_empty() || rest.is_empty() {
            return Err(FailureDomainParseError::InvalidShorthand {
                spec: spec.to_owned(),
            });
        }
        if !is_valid_domain_value(raw_host) {
            return Err(FailureDomainParseError::InvalidValue {
                key: FAILURE_DOMAIN_KEY_HOST.to_owned(),
                value: raw_host.to_owned(),
            });
        }
        if !is_valid_domain_value(rest) {
            return Err(FailureDomainParseError::InvalidValue {
                key: FAILURE_DOMAIN_KEY_DISK.to_owned(),
                value: rest.to_owned(),
            });
        }
        labels.insert(FAILURE_DOMAIN_KEY_HOST.to_owned(), raw_host.to_owned());
        labels.insert(FAILURE_DOMAIN_KEY_DISK.to_owned(), rest.to_owned());
    } else {
        if !is_valid_domain_value(spec) {
            return Err(FailureDomainParseError::InvalidValue {
                key: FAILURE_DOMAIN_KEY_HOST.to_owned(),
                value: spec.to_owned(),
            });
        }
        labels.insert(FAILURE_DOMAIN_KEY_HOST.to_owned(), spec.to_owned());
    }
    Ok(FailureDomainMap { labels })
}

fn validate_comma_cluster_segments(
    raw: &str,
    segments: &[&str],
) -> Result<(), FailureDomainParseError> {
    let mut has_structured_segment = false;
    let mut has_single_equals_segment = false;
    for segment in segments {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            return Err(FailureDomainParseError::EmptySegment);
        }
        let body = trimmed.strip_prefix("CN=").unwrap_or(trimmed);
        let equals_count = body.bytes().filter(|&byte| byte == b'=').count();
        if equals_count == 0 {
            return Err(FailureDomainParseError::MissingEquals {
                entry: trimmed.to_owned(),
            });
        }
        if equals_count >= 2 {
            has_structured_segment = true;
        } else {
            has_single_equals_segment = true;
        }
    }
    if has_structured_segment && has_single_equals_segment {
        return Err(FailureDomainParseError::AmbiguousDelimiter {
            raw: raw.to_owned(),
        });
    }
    Ok(())
}

fn parse_cluster_env_entry(
    entry: &str,
) -> Result<(String, FailureDomainMap), FailureDomainParseError> {
    let trimmed = entry.trim();
    if trimmed.is_empty() {
        return Err(FailureDomainParseError::EmptySegment);
    }
    let body = trimmed.strip_prefix("CN=").unwrap_or(trimmed);
    let Some((raw_node_id, raw_member_spec)) = body.split_once('=') else {
        return Err(FailureDomainParseError::MissingEquals {
            entry: trimmed.to_owned(),
        });
    };
    let node_id = raw_node_id.trim();
    if !is_valid_cluster_node_id(node_id) {
        return Err(FailureDomainParseError::InvalidNodeId {
            node_id: node_id.to_owned(),
        });
    }
    let domains = FailureDomainMap::parse_member_spec(raw_member_spec)?;
    Ok((node_id.to_owned(), domains))
}

/// Pure member view evaluated by cluster layout, placement, drain, and mirror validators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberLayoutView {
    pub node_id: String,
    pub is_witness: bool,
    pub is_voter: bool,
    pub is_active: bool,
    pub is_draining: bool,
    pub grpc_addr: String,
    pub failure_domains: FailureDomainMap,
}

impl MemberLayoutView {
    pub fn is_active_data_member(&self) -> bool {
        !self.is_witness && self.is_active && !self.is_draining
    }

    pub fn is_active_voter(&self) -> bool {
        self.is_voter && self.is_active && !self.is_draining
    }

    fn is_in_permitted_regions(&self, permitted_regions: Option<&BTreeSet<String>>) -> bool {
        match permitted_regions {
            None => true,
            Some(allowed) => self
                .failure_domains
                .region()
                .is_some_and(|region| allowed.contains(region)),
        }
    }
}

/// Cluster-wide layout invariants enforced by [`validate_cluster_layout`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutConstraint {
    pub replication_factor: usize,
    pub spread_key: Option<String>,
    pub require_distinct_voter_domains: bool,
    pub allow_single_node_dev: bool,
}

/// Exhaustive typed rejection returned by layout, placement, drain, and mirror validators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayoutRejection {
    ZeroReplicationFactor,
    DuplicateNodeId {
        node_id: String,
    },
    DuplicateGrpcAddress {
        grpc_addr: String,
    },
    EvenOrInsufficientVoters {
        voter_count: usize,
    },
    InsufficientDataMembers {
        required: usize,
        available: usize,
    },
    MissingFailureDomain {
        node_id: String,
        key: String,
    },
    InsufficientDistinctDomains {
        key: String,
        required: usize,
        available: usize,
    },
    DuplicateVoterDomain {
        key: String,
        value: String,
        nodes: Vec<String>,
    },
    SharedDiskAcrossHosts {
        disk: String,
        hosts: Vec<String>,
    },
    DrainWouldViolateReplication {
        node_id: String,
        required_rf: usize,
        remaining_data_members: usize,
    },
    DrainWouldViolateDomainSpread {
        node_id: String,
        key: String,
        required_rf: usize,
        remaining_domains: usize,
    },
    DrainWouldBreakVoterQuorum {
        node_id: String,
        remaining_voters: usize,
    },
}

impl fmt::Display for LayoutRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroReplicationFactor => {
                write!(f, "replication factor must be at least 1")
            }
            Self::DuplicateNodeId { node_id } => {
                write!(f, "duplicate cluster node_id {node_id:?}")
            }
            Self::DuplicateGrpcAddress { grpc_addr } => {
                write!(f, "duplicate cluster gRPC address {grpc_addr:?}")
            }
            Self::EvenOrInsufficientVoters { voter_count } => write!(
                f,
                "invalid voter count {voter_count}: \
                 require an odd voter count >= {MIN_HA_VOTER_COUNT}"
            ),
            Self::InsufficientDataMembers {
                required,
                available,
            } => write!(
                f,
                "insufficient active data members: required {required}, available {available}"
            ),
            Self::MissingFailureDomain { node_id, key } => write!(
                f,
                "member {node_id:?} is missing required failure domain label {key:?}"
            ),
            Self::InsufficientDistinctDomains {
                key,
                required,
                available,
            } => write!(
                f,
                "insufficient distinct {key:?} failure domains: \
                 required {required}, available {available}"
            ),
            Self::DuplicateVoterDomain { key, value, nodes } => write!(
                f,
                "multiple voters share failure domain {key}={value}: {}",
                nodes.join(", ")
            ),
            Self::SharedDiskAcrossHosts { disk, hosts } => write!(
                f,
                "disk {disk:?} is shared across distinct hosts: {}",
                hosts.join(", ")
            ),
            Self::DrainWouldViolateReplication {
                node_id,
                required_rf,
                remaining_data_members,
            } => write!(
                f,
                "draining {node_id:?} would leave {remaining_data_members} \
                 active data members below required RF {required_rf}"
            ),
            Self::DrainWouldViolateDomainSpread {
                node_id,
                key,
                required_rf,
                remaining_domains,
            } => write!(
                f,
                "draining {node_id:?} would leave {remaining_domains} \
                 distinct {key:?} domains below required RF {required_rf}"
            ),
            Self::DrainWouldBreakVoterQuorum {
                node_id,
                remaining_voters,
            } => write!(
                f,
                "draining voter {node_id:?} would leave {remaining_voters} \
                 voters below minimum quorum size {MIN_HA_VOTER_COUNT}"
            ),
        }
    }
}

impl std::error::Error for LayoutRejection {}

/// Validate cluster-wide membership, voter quorum, data availability, shared-disk
/// isolation, and failure-domain spread invariants.
pub fn validate_cluster_layout(
    members: &[MemberLayoutView],
    constraint: &LayoutConstraint,
) -> Result<(), LayoutRejection> {
    if constraint.replication_factor == 0 {
        return Err(LayoutRejection::ZeroReplicationFactor);
    }
    validate_unique_node_ids(members)?;
    validate_unique_grpc_addresses(members)?;

    let active_members: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| member.is_active && !member.is_draining)
        .collect();
    validate_no_shared_disks_across_hosts(&active_members)?;

    let active_voters: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| member.is_active_voter())
        .collect();
    validate_voter_count(active_voters.len(), constraint.allow_single_node_dev)?;

    let active_data_members: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| member.is_active_data_member())
        .collect();
    if active_data_members.len() < constraint.replication_factor {
        return Err(LayoutRejection::InsufficientDataMembers {
            required: constraint.replication_factor,
            available: active_data_members.len(),
        });
    }

    if let Some(spread_key) = constraint.spread_key.as_deref() {
        validate_required_spread_labels(&active_data_members, spread_key)?;
        validate_required_spread_labels(&active_voters, spread_key)?;
        validate_distinct_data_domains(
            &active_data_members,
            spread_key,
            constraint.replication_factor,
        )?;
        if constraint.require_distinct_voter_domains {
            validate_distinct_voter_domains(&active_voters, spread_key)?;
        }
    }

    Ok(())
}

/// Validate that a collection with `replication_factor`, optional `spread_key`,
/// and optional `permitted_regions` can be placed across active data members.
pub fn validate_collection_placement(
    members: &[MemberLayoutView],
    replication_factor: usize,
    spread_key: Option<&str>,
    permitted_regions: Option<&BTreeSet<String>>,
) -> Result<(), LayoutRejection> {
    if replication_factor == 0 {
        return Err(LayoutRejection::ZeroReplicationFactor);
    }
    validate_unique_node_ids(members)?;

    let eligible: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| {
            member.is_active_data_member() && member.is_in_permitted_regions(permitted_regions)
        })
        .collect();
    validate_no_shared_disks_across_hosts(&eligible)?;

    if eligible.len() < replication_factor {
        return Err(LayoutRejection::InsufficientDataMembers {
            required: replication_factor,
            available: eligible.len(),
        });
    }

    if let Some(key) = spread_key {
        validate_required_spread_labels(&eligible, key)?;
        validate_distinct_data_domains(&eligible, key, replication_factor)?;
    }

    Ok(())
}

/// Validate that draining `draining_node_id` will not violate `max_placed_rf`,
/// distinct `spread_key` domains, or minimum control-plane voter quorum.
pub fn validate_drain_feasibility(
    members: &[MemberLayoutView],
    draining_node_id: &str,
    max_placed_rf: usize,
    spread_key: Option<&str>,
) -> Result<(), LayoutRejection> {
    validate_unique_node_ids(members)?;

    let draining_member = members
        .iter()
        .find(|member| member.node_id == draining_node_id);
    let remaining_data_members: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| member.node_id != draining_node_id && member.is_active_data_member())
        .collect();
    let remaining_voter_count = members
        .iter()
        .filter(|member| member.node_id != draining_node_id && member.is_active_voter())
        .count();

    if max_placed_rf > 0 {
        if remaining_data_members.len() < max_placed_rf {
            return Err(LayoutRejection::DrainWouldViolateReplication {
                node_id: draining_node_id.to_owned(),
                required_rf: max_placed_rf,
                remaining_data_members: remaining_data_members.len(),
            });
        }
        if let Some(key) = spread_key {
            validate_required_spread_labels(&remaining_data_members, key)?;
            let remaining_domains = distinct_domain_count(&remaining_data_members, key);
            if remaining_domains < max_placed_rf {
                return Err(LayoutRejection::DrainWouldViolateDomainSpread {
                    node_id: draining_node_id.to_owned(),
                    key: key.to_owned(),
                    required_rf: max_placed_rf,
                    remaining_domains,
                });
            }
        }
    }

    let draining_is_voter = draining_member.is_some_and(|member| member.is_voter);
    if draining_is_voter && remaining_voter_count < MIN_HA_VOTER_COUNT {
        return Err(LayoutRejection::DrainWouldBreakVoterQuorum {
            node_id: draining_node_id.to_owned(),
            remaining_voters: remaining_voter_count,
        });
    }

    Ok(())
}

/// Deterministically select `replication_factor - 1` mirrors for `owner_id`.
///
/// Excludes `owner_id`, witnesses, inactive members, draining members, and
/// members outside `permitted_regions`. Strictly prefers distinct `spread_key`,
/// `host`, and `disk` values, and fails closed with [`LayoutRejection`] when
/// distinct `spread_key` domains cannot be satisfied (never silently
/// co-locating).
pub fn select_strict_spread_mirrors(
    owner_id: &str,
    members: &[MemberLayoutView],
    replication_factor: usize,
    spread_key: Option<&str>,
    permitted_regions: Option<&BTreeSet<String>>,
) -> Result<Vec<String>, LayoutRejection> {
    if replication_factor == 0 {
        return Err(LayoutRejection::ZeroReplicationFactor);
    }
    validate_unique_node_ids(members)?;

    let eligible: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| {
            member.is_active_data_member() && member.is_in_permitted_regions(permitted_regions)
        })
        .collect();
    validate_no_shared_disks_across_hosts(&eligible)?;

    let Some(owner) = eligible
        .iter()
        .copied()
        .find(|member| member.node_id == owner_id)
    else {
        return Err(LayoutRejection::InsufficientDataMembers {
            required: replication_factor,
            available: eligible.len(),
        });
    };

    if eligible.len() < replication_factor {
        return Err(LayoutRejection::InsufficientDataMembers {
            required: replication_factor,
            available: eligible.len(),
        });
    }

    if let Some(key) = spread_key {
        validate_required_spread_labels(&eligible, key)?;
    }

    let mirror_count_required = replication_factor - 1;
    if mirror_count_required == 0 {
        return Ok(Vec::new());
    }

    let mut candidates: Vec<&MemberLayoutView> = eligible
        .into_iter()
        .filter(|member| member.node_id != owner_id)
        .collect();
    candidates.sort_by(|left, right| left.node_id.cmp(&right.node_id));

    let mut used_spread_values: BTreeSet<&str> = BTreeSet::new();
    let mut used_hosts: BTreeSet<&str> = BTreeSet::new();
    let mut used_disks: BTreeSet<&str> = BTreeSet::new();

    if let Some(key) = spread_key {
        let owner_domain = owner
            .failure_domains
            .domain_value(key)
            .expect("invariant: owner spread label verified above");
        used_spread_values.insert(owner_domain);
    }
    if let Some(host) = owner.failure_domains.host() {
        used_hosts.insert(host);
    }
    if let Some(disk) = owner.failure_domains.disk() {
        used_disks.insert(disk);
    }

    let mut chosen: Vec<String> = Vec::with_capacity(mirror_count_required);
    let mut chosen_ids: BTreeSet<&str> = BTreeSet::new();
    chosen_ids.insert(owner.node_id.as_str());

    while chosen.len() < mirror_count_required {
        let next = pick_next_strict_mirror(
            &candidates,
            &chosen_ids,
            spread_key,
            &used_spread_values,
            &used_hosts,
            &used_disks,
        );
        let Some(selected) = next else {
            if let Some(key) = spread_key {
                return Err(LayoutRejection::InsufficientDistinctDomains {
                    key: key.to_owned(),
                    required: replication_factor,
                    available: used_spread_values.len(),
                });
            }
            return Err(LayoutRejection::InsufficientDataMembers {
                required: replication_factor,
                available: chosen.len() + 1,
            });
        };

        chosen_ids.insert(selected.node_id.as_str());
        chosen.push(selected.node_id.clone());
        if let Some(key) = spread_key {
            let domain = selected
                .failure_domains
                .domain_value(key)
                .expect("invariant: candidate spread label verified above");
            let inserted = used_spread_values.insert(domain);
            assert!(
                inserted,
                "invariant: strict mirror selection must never reuse spread_key domain"
            );
        }
        if let Some(host) = selected.failure_domains.host() {
            used_hosts.insert(host);
        }
        if let Some(disk) = selected.failure_domains.disk() {
            used_disks.insert(disk);
        }
    }

    assert_eq!(
        chosen.len(),
        mirror_count_required,
        "invariant: selected mirror count must match replication_factor - 1"
    );
    assert!(
        !chosen.iter().any(|id| id == owner_id),
        "invariant: owner must never appear in mirror list"
    );
    if spread_key.is_some() {
        assert_eq!(
            used_spread_values.len(),
            replication_factor,
            "invariant: all replicas must occupy distinct spread_key domains"
        );
    }

    Ok(chosen)
}

fn pick_next_strict_mirror<'a>(
    candidates: &[&'a MemberLayoutView],
    chosen_ids: &BTreeSet<&str>,
    spread_key: Option<&str>,
    used_spread_values: &BTreeSet<&str>,
    used_hosts: &BTreeSet<&str>,
    used_disks: &BTreeSet<&str>,
) -> Option<&'a MemberLayoutView> {
    let mut best: Option<(u8, &'a MemberLayoutView)> = None;
    for &candidate in candidates {
        if chosen_ids.contains(candidate.node_id.as_str()) {
            continue;
        }
        if let Some(key) = spread_key {
            let domain = candidate
                .failure_domains
                .domain_value(key)
                .expect("invariant: candidate spread label verified above");
            if used_spread_values.contains(domain) {
                continue;
            }
        }
        let host_collides = candidate
            .failure_domains
            .host()
            .is_some_and(|host| used_hosts.contains(host));
        let disk_collides = candidate
            .failure_domains
            .disk()
            .is_some_and(|disk| used_disks.contains(disk));
        let tier = match (host_collides, disk_collides) {
            (false, false) => 0,
            (false, true) => 1,
            (true, false) => 2,
            (true, true) => 3,
        };
        if best.is_none_or(|(best_tier, _)| tier < best_tier) {
            best = Some((tier, candidate));
            if tier == 0 {
                break;
            }
        }
    }
    best.map(|(_, member)| member)
}

fn validate_unique_node_ids(members: &[MemberLayoutView]) -> Result<(), LayoutRejection> {
    let mut seen_node_ids = BTreeSet::new();
    for member in members {
        if !seen_node_ids.insert(member.node_id.as_str()) {
            return Err(LayoutRejection::DuplicateNodeId {
                node_id: member.node_id.clone(),
            });
        }
    }
    Ok(())
}

fn validate_unique_grpc_addresses(members: &[MemberLayoutView]) -> Result<(), LayoutRejection> {
    let mut seen_addrs = BTreeSet::new();
    for member in members {
        let addr = member.grpc_addr.trim();
        if !addr.is_empty() && !seen_addrs.insert(addr) {
            return Err(LayoutRejection::DuplicateGrpcAddress {
                grpc_addr: addr.to_owned(),
            });
        }
    }
    Ok(())
}

fn validate_voter_count(
    voter_count: usize,
    allow_single_node_dev: bool,
) -> Result<(), LayoutRejection> {
    if allow_single_node_dev && voter_count == 1 {
        return Ok(());
    }
    if voter_count < MIN_HA_VOTER_COUNT || voter_count.is_multiple_of(2) {
        return Err(LayoutRejection::EvenOrInsufficientVoters { voter_count });
    }
    Ok(())
}

fn validate_no_shared_disks_across_hosts(
    members: &[&MemberLayoutView],
) -> Result<(), LayoutRejection> {
    let mut hosts_by_disk: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for member in members {
        if let (Some(host), Some(disk)) =
            (member.failure_domains.host(), member.failure_domains.disk())
        {
            hosts_by_disk
                .entry(disk.to_owned())
                .or_default()
                .insert(host.to_owned());
        }
    }
    for (disk, hosts) in hosts_by_disk {
        if hosts.len() > 1 {
            return Err(LayoutRejection::SharedDiskAcrossHosts {
                disk,
                hosts: hosts.into_iter().collect(),
            });
        }
    }
    Ok(())
}

fn validate_required_spread_labels(
    members: &[&MemberLayoutView],
    spread_key: &str,
) -> Result<(), LayoutRejection> {
    for member in members {
        if member.failure_domains.domain_value(spread_key).is_none() {
            return Err(LayoutRejection::MissingFailureDomain {
                node_id: member.node_id.clone(),
                key: spread_key.to_owned(),
            });
        }
    }
    Ok(())
}

fn distinct_domain_count(members: &[&MemberLayoutView], spread_key: &str) -> usize {
    let domains: BTreeSet<&str> = members
        .iter()
        .filter_map(|member| member.failure_domains.domain_value(spread_key))
        .collect();
    domains.len()
}

fn validate_distinct_data_domains(
    data_members: &[&MemberLayoutView],
    spread_key: &str,
    required: usize,
) -> Result<(), LayoutRejection> {
    let available = distinct_domain_count(data_members, spread_key);
    if available < required {
        return Err(LayoutRejection::InsufficientDistinctDomains {
            key: spread_key.to_owned(),
            required,
            available,
        });
    }
    Ok(())
}

fn validate_distinct_voter_domains(
    voters: &[&MemberLayoutView],
    spread_key: &str,
) -> Result<(), LayoutRejection> {
    let mut nodes_by_domain: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for voter in voters {
        let value = voter
            .failure_domains
            .domain_value(spread_key)
            .expect("invariant: voter spread label verified above");
        nodes_by_domain
            .entry(value.to_owned())
            .or_default()
            .push(voter.node_id.clone());
    }
    for (value, mut nodes) in nodes_by_domain {
        if nodes.len() > 1 {
            nodes.sort();
            return Err(LayoutRejection::DuplicateVoterDomain {
                key: spread_key.to_owned(),
                value,
                nodes,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn domains(spec: &str) -> FailureDomainMap {
        FailureDomainMap::parse_member_spec(spec).expect("invariant: valid test domain spec")
    }

    fn data_voter(node_id: &str, port: u16, spec: &str) -> MemberLayoutView {
        MemberLayoutView {
            node_id: node_id.to_owned(),
            is_witness: false,
            is_voter: true,
            is_active: true,
            is_draining: false,
            grpc_addr: format!("10.0.0.1:{port}"),
            failure_domains: domains(spec),
        }
    }

    fn witness_voter(node_id: &str, port: u16, spec: &str) -> MemberLayoutView {
        MemberLayoutView {
            node_id: node_id.to_owned(),
            is_witness: true,
            is_voter: true,
            is_active: true,
            is_draining: false,
            grpc_addr: format!("10.0.0.1:{port}"),
            failure_domains: domains(spec),
        }
    }

    #[test]
    fn parses_shorthand_structured_and_cluster_env_and_rejects_malformed() {
        let host_only =
            FailureDomainMap::parse_member_spec("h1").expect("invariant: host shorthand parses");
        assert_eq!(host_only.host(), Some("h1"));
        assert_eq!(host_only.disk(), None);

        let host_disk = FailureDomainMap::parse_member_spec("h1/nvme0")
            .expect("invariant: host/disk shorthand parses");
        assert_eq!(host_disk.host(), Some("h1"));
        assert_eq!(host_disk.disk(), Some("nvme0"));

        let structured = FailureDomainMap::parse_member_spec(
            "region=us-east-1,zone=us-east-1a,rack=r01,host=h1,disk=d1,custom_tier-1=gold",
        )
        .expect("invariant: structured spec parses");
        assert_eq!(structured.region(), Some("us-east-1"));
        assert_eq!(structured.zone(), Some("us-east-1a"));
        assert_eq!(structured.rack(), Some("r01"));
        assert_eq!(structured.host(), Some("h1"));
        assert_eq!(structured.disk(), Some("d1"));
        assert_eq!(structured.get("custom_tier-1"), Some("gold"));
        assert_eq!(structured.domain_value("zone"), Some("us-east-1a"));

        let peer = domains("region=us-east-1,zone=us-east-1b,host=h2");
        assert!(structured.shares_domain(&peer, "region"));
        assert!(!structured.shares_domain(&peer, "zone"));
        assert!(!structured.shares_domain(&peer, "disk"));

        assert_eq!(
            SpreadLevel::parse("zone").expect("invariant: canonical zone"),
            SpreadLevel::Zone
        );
        assert_eq!(
            SpreadLevel::parse("power_shelf").expect("invariant: custom level"),
            SpreadLevel::Custom("power_shelf".to_owned())
        );
        assert!(SpreadLevel::parse("Zone").is_err());

        // Reject malformed member specs.
        for bad in [
            "",
            "   ",
            "/d1",
            "h1/",
            "h1/d1/extra",
            "region=r1,region=r2",
            "region=,zone=z1",
            "=r1",
            "Region=r1",
            "region=r1,zone=z1:host=h1",
            "region=r1,",
            "region=r1,bare",
        ] {
            assert!(
                FailureDomainMap::parse_member_spec(bad).is_err(),
                "expected member spec {bad:?} to fail"
            );
        }

        // Legacy comma-separated shorthand env.
        let legacy_env = FailureDomainMap::parse_cluster_env("CN=n1=h1/d1,n2=h2/d2")
            .expect("invariant: legacy env parses");
        assert_eq!(legacy_env.len(), 2);
        assert_eq!(legacy_env["n1"].host(), Some("h1"));
        assert_eq!(legacy_env["n1"].disk(), Some("d1"));
        assert_eq!(legacy_env["n2"].host(), Some("h2"));
        assert_eq!(legacy_env["n2"].disk(), Some("d2"));

        // Structured colon-separated with semicolon entry delimiter.
        let colon_env = FailureDomainMap::parse_cluster_env(
            "n1=region=r1:zone=z1:host=h1:disk=d1;n2=region=r1:zone=z2:host=h2:disk=d2",
        )
        .expect("invariant: colon structured env parses");
        assert_eq!(colon_env["n1"].zone(), Some("z1"));
        assert_eq!(colon_env["n2"].disk(), Some("d2"));

        // Structured comma-separated with semicolon entry delimiter.
        let comma_env =
            FailureDomainMap::parse_cluster_env("n1=region=r1,zone=z1;n2=region=r2,zone=z2")
                .expect("invariant: comma structured env parses");
        assert_eq!(comma_env["n1"].region(), Some("r1"));
        assert_eq!(comma_env["n2"].zone(), Some("z2"));

        // Empty env returns empty map.
        assert!(FailureDomainMap::parse_cluster_env("   ")
            .expect("invariant: blank env returns empty")
            .is_empty());

        // Reject duplicate node_id, ambiguous delimiters, and malformed env syntax.
        for bad_env in [
            "n1=h1,n1=h2",
            "CN=n1=h1,n1=h2",
            "n1=region=r1,zone=z1",
            "n1=region=r1,zone=z1,n2=region=r2,zone=z2",
            "n1=h1,n2=",
            "=h1",
            "n1=h1;;n2=h2",
            "n1=h1,",
            "garbage",
        ] {
            assert!(
                FailureDomainMap::parse_cluster_env(bad_env).is_err(),
                "expected cluster env {bad_env:?} to fail closed"
            );
        }
    }

    #[test]
    fn validate_cluster_layout_rejects_impossible_topologies() {
        let valid_3 = vec![
            data_voter("n1", 5001, "region=us-east,zone=z1,host=h1,disk=d1"),
            data_voter("n2", 5002, "region=us-east,zone=z2,host=h2,disk=d2"),
            data_voter("n3", 5003, "region=us-east,zone=z3,host=h3,disk=d3"),
        ];
        let constraint = LayoutConstraint {
            replication_factor: 3,
            spread_key: Some("zone".to_owned()),
            require_distinct_voter_domains: true,
            allow_single_node_dev: false,
        };
        assert_eq!(validate_cluster_layout(&valid_3, &constraint), Ok(()));

        // RF = 0 rejected.
        let rf_zero = LayoutConstraint {
            replication_factor: 0,
            ..constraint.clone()
        };
        assert_eq!(
            validate_cluster_layout(&valid_3, &rf_zero),
            Err(LayoutRejection::ZeroReplicationFactor)
        );

        // RF = 3 with 2 data + 1 witness rejected (witness never counts as data member).
        let two_data_one_witness = vec![
            data_voter("n1", 5001, "zone=z1,host=h1,disk=d1"),
            data_voter("n2", 5002, "zone=z2,host=h2,disk=d2"),
            witness_voter("w1", 5003, "zone=z3,host=h3,disk=d3"),
        ];
        assert_eq!(
            validate_cluster_layout(&two_data_one_witness, &constraint),
            Err(LayoutRejection::InsufficientDataMembers {
                required: 3,
                available: 2,
            })
        );

        // RF = 3 across only 2 zones rejected.
        let two_zones = vec![
            data_voter("n1", 5001, "zone=z1,host=h1,disk=d1"),
            data_voter("n2", 5002, "zone=z1,host=h2,disk=d2"),
            data_voter("n3", 5003, "zone=z2,host=h3,disk=d3"),
        ];
        assert_eq!(
            validate_cluster_layout(&two_zones, &constraint),
            Err(LayoutRejection::InsufficientDistinctDomains {
                key: "zone".to_owned(),
                required: 3,
                available: 2,
            })
        );

        // Duplicate voter zone rejected even when RF=2 satisfies data spread.
        let rf2_distinct_voters = LayoutConstraint {
            replication_factor: 2,
            ..constraint.clone()
        };
        assert_eq!(
            validate_cluster_layout(&two_zones, &rf2_distinct_voters),
            Err(LayoutRejection::DuplicateVoterDomain {
                key: "zone".to_owned(),
                value: "z1".to_owned(),
                nodes: vec!["n1".to_owned(), "n2".to_owned()],
            })
        );

        // Shared disk across distinct hosts rejected.
        let shared_disk = vec![
            data_voter("n1", 5001, "zone=z1,host=h1,disk=san0"),
            data_voter("n2", 5002, "zone=z2,host=h2,disk=san0"),
            data_voter("n3", 5003, "zone=z3,host=h3,disk=d3"),
        ];
        assert_eq!(
            validate_cluster_layout(&shared_disk, &constraint),
            Err(LayoutRejection::SharedDiskAcrossHosts {
                disk: "san0".to_owned(),
                hosts: vec!["h1".to_owned(), "h2".to_owned()],
            })
        );

        // Even voter counts (2 and 4) rejected; single node requires allow_single_node_dev.
        let two_voters = vec![
            data_voter("n1", 5001, "zone=z1,host=h1"),
            data_voter("n2", 5002, "zone=z2,host=h2"),
        ];
        assert_eq!(
            validate_cluster_layout(&two_voters, &rf2_distinct_voters),
            Err(LayoutRejection::EvenOrInsufficientVoters { voter_count: 2 })
        );

        let mut four_voters = valid_3.clone();
        four_voters.push(data_voter(
            "n4",
            5004,
            "region=us-east,zone=z4,host=h4,disk=d4",
        ));
        assert_eq!(
            validate_cluster_layout(&four_voters, &constraint),
            Err(LayoutRejection::EvenOrInsufficientVoters { voter_count: 4 })
        );

        let single_node = vec![data_voter("n1", 5001, "zone=z1,host=h1")];
        let rf1_prod = LayoutConstraint {
            replication_factor: 1,
            spread_key: Some("zone".to_owned()),
            require_distinct_voter_domains: true,
            allow_single_node_dev: false,
        };
        assert_eq!(
            validate_cluster_layout(&single_node, &rf1_prod),
            Err(LayoutRejection::EvenOrInsufficientVoters { voter_count: 1 })
        );
        let rf1_dev = LayoutConstraint {
            allow_single_node_dev: true,
            ..rf1_prod
        };
        assert_eq!(validate_cluster_layout(&single_node, &rf1_dev), Ok(()));

        // Duplicate node_id and duplicate gRPC address rejected.
        let dup_id = vec![
            data_voter("n1", 5001, "zone=z1,host=h1"),
            data_voter("n1", 5002, "zone=z2,host=h2"),
            data_voter("n3", 5003, "zone=z3,host=h3"),
        ];
        assert_eq!(
            validate_cluster_layout(&dup_id, &constraint),
            Err(LayoutRejection::DuplicateNodeId {
                node_id: "n1".to_owned(),
            })
        );

        let dup_addr = vec![
            data_voter("n1", 5001, "zone=z1,host=h1"),
            data_voter("n2", 5001, "zone=z2,host=h2"),
            data_voter("n3", 5003, "zone=z3,host=h3"),
        ];
        assert_eq!(
            validate_cluster_layout(&dup_addr, &constraint),
            Err(LayoutRejection::DuplicateGrpcAddress {
                grpc_addr: "10.0.0.1:5001".to_owned(),
            })
        );

        // Missing spread_key label rejected.
        let missing_label = vec![
            data_voter("n1", 5001, "zone=z1,host=h1"),
            data_voter("n2", 5002, "host=h2"),
            data_voter("n3", 5003, "zone=z3,host=h3"),
        ];
        assert_eq!(
            validate_cluster_layout(&missing_label, &constraint),
            Err(LayoutRejection::MissingFailureDomain {
                node_id: "n2".to_owned(),
                key: "zone".to_owned(),
            })
        );
    }

    #[test]
    fn validate_collection_placement_enforces_permitted_regions_and_spread() {
        let members = vec![
            data_voter("eu-1", 5001, "region=eu-west,zone=eu-a,host=h1,disk=d1"),
            data_voter("eu-2", 5002, "region=eu-west,zone=eu-b,host=h2,disk=d2"),
            data_voter("eu-3", 5003, "region=eu-west,zone=eu-c,host=h3,disk=d3"),
            data_voter("us-1", 5004, "region=us-east,zone=us-a,host=h4,disk=d4"),
        ];
        let eu_only: BTreeSet<String> = ["eu-west".to_owned()].into_iter().collect();
        let us_only: BTreeSet<String> = ["us-east".to_owned()].into_iter().collect();

        assert_eq!(
            validate_collection_placement(&members, 3, Some("zone"), Some(&eu_only)),
            Ok(())
        );
        assert_eq!(
            validate_collection_placement(&members, 2, Some("zone"), Some(&us_only)),
            Err(LayoutRejection::InsufficientDataMembers {
                required: 2,
                available: 1,
            })
        );

        // Region with 3 nodes across only 2 zones must reject RF=3 zone spread.
        let clustered_eu = vec![
            data_voter("eu-1", 5001, "region=eu-west,zone=eu-a,host=h1"),
            data_voter("eu-2", 5002, "region=eu-west,zone=eu-a,host=h2"),
            data_voter("eu-3", 5003, "region=eu-west,zone=eu-b,host=h3"),
            data_voter("us-1", 5004, "region=us-east,zone=us-a,host=h4"),
        ];
        assert_eq!(
            validate_collection_placement(&clustered_eu, 3, Some("zone"), Some(&eu_only)),
            Err(LayoutRejection::InsufficientDistinctDomains {
                key: "zone".to_owned(),
                required: 3,
                available: 2,
            })
        );
    }

    #[test]
    fn validate_drain_feasibility_refuses_unsafe_drain_until_replacement_joins() {
        let mut members = vec![
            data_voter("n1", 5001, "zone=z1,host=h1,disk=d1"),
            data_voter("n2", 5002, "zone=z2,host=h2,disk=d2"),
            data_voter("n3", 5003, "zone=z3,host=h3,disk=d3"),
        ];

        // Draining 3rd node with RF=3 fails replication check.
        assert_eq!(
            validate_drain_feasibility(&members, "n3", 3, Some("zone")),
            Err(LayoutRejection::DrainWouldViolateReplication {
                node_id: "n3".to_owned(),
                required_rf: 3,
                remaining_data_members: 2,
            })
        );

        // Even with RF=2, draining 3rd voter breaks minimum voter quorum.
        assert_eq!(
            validate_drain_feasibility(&members, "n3", 2, Some("zone")),
            Err(LayoutRejection::DrainWouldBreakVoterQuorum {
                node_id: "n3".to_owned(),
                remaining_voters: 2,
            })
        );

        // Adding a 4th node in the WRONG zone (z1) still leaves only 2 zones if n3 drains.
        let mut wrong_zone_replacement = members.clone();
        wrong_zone_replacement.push(data_voter("n4", 5004, "zone=z1,host=h4,disk=d4"));
        assert_eq!(
            validate_drain_feasibility(&wrong_zone_replacement, "n3", 3, Some("zone")),
            Err(LayoutRejection::DrainWouldViolateDomainSpread {
                node_id: "n3".to_owned(),
                key: "zone".to_owned(),
                required_rf: 3,
                remaining_domains: 2,
            })
        );

        // Once a 4th replacement voter joins in a valid domain (z3), drain succeeds.
        members.push(data_voter("n4", 5004, "zone=z3,host=h4,disk=d4"));
        assert_eq!(
            validate_drain_feasibility(&members, "n3", 3, Some("zone")),
            Ok(())
        );
    }

    #[test]
    fn select_strict_spread_mirrors_excludes_ineligible_and_fails_closed() {
        let mut draining = data_voter("n4", 5004, "region=us-east,zone=z2,host=h4,disk=d4");
        draining.is_draining = true;

        let members = vec![
            data_voter("n1", 5001, "region=us-east,zone=z1,host=h1,disk=d1"),
            data_voter("n2", 5002, "region=us-east,zone=z1,host=h2,disk=d2"),
            data_voter("n3", 5003, "region=us-east,zone=z2,host=h3,disk=d3"),
            draining,
            data_voter("n5", 5005, "region=us-east,zone=z3,host=h5,disk=d5"),
            witness_voter("w1", 5006, "region=us-east,zone=z4,host=h6,disk=d6"),
            data_voter("eu-1", 5007, "region=eu-west,zone=z5,host=h7,disk=d7"),
        ];
        let us_only: BTreeSet<String> = ["us-east".to_owned()].into_iter().collect();

        // Must pick n3 (z2) and n5 (z3); never n2 (same zone z1), n4 (draining), w1, or eu-1.
        let mirrors = select_strict_spread_mirrors("n1", &members, 3, Some("zone"), Some(&us_only))
            .expect("invariant: 3 distinct us-east zones available");
        assert_eq!(mirrors, vec!["n3".to_owned(), "n5".to_owned()]);

        // Requesting RF=4 in us-east must fail closed (cannot pick witness w1 or co-locate on n2).
        assert_eq!(
            select_strict_spread_mirrors("n1", &members, 4, Some("zone"), Some(&us_only)),
            Err(LayoutRejection::InsufficientDistinctDomains {
                key: "zone".to_owned(),
                required: 4,
                available: 3,
            })
        );

        // Two data nodes in same zone + one witness in another zone fails closed for RF=3.
        let witness_cannot_substitute = vec![
            data_voter("n1", 5001, "zone=z1,host=h1"),
            data_voter("n2", 5002, "zone=z2,host=h2"),
            witness_voter("w1", 5003, "zone=z3,host=h3"),
        ];
        assert_eq!(
            select_strict_spread_mirrors("n1", &witness_cannot_substitute, 3, Some("zone"), None),
            Err(LayoutRejection::InsufficientDataMembers {
                required: 3,
                available: 2,
            })
        );
    }

    #[test]
    fn failure_domain_validator_rejects_impossible_layouts_after_node_kill() {
        // 4 data nodes across 3 zones (n1,n2 in z1; n3 in z2; n4 in z3).
        // 3 voters sit in distinct zones (n1 in z1, n3 in z2, n4 in z3); n2 is a non-voting data node.
        let mut n2 = data_voter("n2", 5002, "region=us-east,zone=z1,host=h2,disk=d2");
        n2.is_voter = false;
        let mut members = vec![
            data_voter("n1", 5001, "region=us-east,zone=z1,host=h1,disk=d1"),
            n2,
            data_voter("n3", 5003, "region=us-east,zone=z2,host=h3,disk=d3"),
            data_voter("n4", 5004, "region=us-east,zone=z3,host=h4,disk=d4"),
        ];
        let constraint = LayoutConstraint {
            replication_factor: 3,
            spread_key: Some("zone".to_owned()),
            require_distinct_voter_domains: true,
            allow_single_node_dev: false,
        };

        assert_eq!(validate_cluster_layout(&members, &constraint), Ok(()));
        assert_eq!(
            validate_collection_placement(&members, 3, Some("zone"), None),
            Ok(())
        );
        assert_eq!(
            select_strict_spread_mirrors("n1", &members, 3, Some("zone"), None)
                .expect("invariant: mirrors exist before kill"),
            vec!["n3".to_owned(), "n4".to_owned()]
        );

        // Kill n4 (sole member in zone z3): 3 active data nodes still survive (n1, n2, n3),
        // but only 2 zones remain. Placement and mirror selection must fail closed instead of
        // silently co-locating two copies in z1.
        members[3].is_active = false;

        assert_eq!(
            validate_cluster_layout(&members, &constraint),
            Err(LayoutRejection::EvenOrInsufficientVoters { voter_count: 2 })
        );
        assert_eq!(
            validate_collection_placement(&members, 3, Some("zone"), None),
            Err(LayoutRejection::InsufficientDistinctDomains {
                key: "zone".to_owned(),
                required: 3,
                available: 2,
            })
        );
        assert_eq!(
            select_strict_spread_mirrors("n1", &members, 3, Some("zone"), None),
            Err(LayoutRejection::InsufficientDistinctDomains {
                key: "zone".to_owned(),
                required: 3,
                available: 2,
            })
        );

        // Even if a witness in z3 preserves a 3-voter quorum across 3 zones, killing the sole
        // data member in z3 still leaves only 2 data zones and must reject RF=3 layout/spread.
        members.push(witness_voter(
            "w3",
            5005,
            "region=us-east,zone=z3,host=h5,disk=d5",
        ));
        assert_eq!(
            validate_cluster_layout(&members, &constraint),
            Err(LayoutRejection::InsufficientDistinctDomains {
                key: "zone".to_owned(),
                required: 3,
                available: 2,
            })
        );
    }
}
