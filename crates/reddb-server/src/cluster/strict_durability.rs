//! Pure strict cross-region write-quorum and recovery-quorum intersection state
//! machine (ADR 0089 Step 4 Increment 1).
//!
//! This module is intentionally free of filesystem, clock, and network I/O so
//! strict cross-region durability rules, quorum intersection proofs, joint
//! membership transitions, and write ACK progress are evaluated deterministically.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

/// Maximum eligible remote replica count for which exhaustive bitmask subset
/// verification runs alongside the analytical intersection proof.
pub const EXHAUSTIVE_VERIFICATION_MAX_REPLICAS: usize = 16;

const _: () = assert!(EXHAUSTIVE_VERIFICATION_MAX_REPLICAS == 16);
const _: () = assert!(EXHAUSTIVE_VERIFICATION_MAX_REPLICAS < 31);

/// Storage durability class of a cluster replica participating in a range.
///
/// Only [`ReplicaDurabilityClass::FullDurable`] may count toward strict
/// cross-region write durability or recovery quorums. Witnesses, archives,
/// relays, in-memory copies, and async-WAL replicas are explicitly disqualified.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaDurabilityClass {
    FullDurable,
    AsyncWal,
    InMemory,
    Witness,
    Archive,
    Relay,
}

impl ReplicaDurabilityClass {
    /// Returns `true` only for replicas that hold a full, gap-free, fsync-backed
    /// copy eligible to satisfy strict cross-region write and recovery quorums.
    pub fn is_strict_data_eligible(self) -> bool {
        matches!(self, Self::FullDurable)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullDurable => "full_durable",
            Self::AsyncWal => "async_wal",
            Self::InMemory => "in_memory",
            Self::Witness => "witness",
            Self::Archive => "archive",
            Self::Relay => "relay",
        }
    }
}

impl fmt::Display for ReplicaDurabilityClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Identity, failure-domain region, and durability class for one replica.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReplicaDescriptor {
    pub node_id: String,
    pub region: String,
    pub durability_class: ReplicaDurabilityClass,
}

impl ReplicaDescriptor {
    pub fn new(
        node_id: impl Into<String>,
        region: impl Into<String>,
        durability_class: ReplicaDurabilityClass,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            region: region.into(),
            durability_class,
        }
    }

    pub fn is_strict_data_eligible(&self) -> bool {
        self.durability_class.is_strict_data_eligible()
    }
}

/// Strict cross-region write and recovery quorum specification for a single
/// range membership configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrictQuorumSpec {
    pub owner_id: String,
    pub owner_region: String,
    pub local_replicas: Vec<ReplicaDescriptor>,
    pub remote_replicas: Vec<ReplicaDescriptor>,
    pub local_write_quorum: usize,
    pub remote_write_regions_min: usize,
    pub remote_recovery_quorum_min: usize,
}

/// Typed validation failure for [`StrictQuorumSpec`] and [`JointQuorumSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrictQuorumError {
    EmptyIdentifier {
        field: &'static str,
    },
    DuplicateNodeId {
        node_id: String,
    },
    MisplacedLocalReplica {
        node_id: String,
        expected_region: String,
        observed_region: String,
    },
    MisplacedRemoteReplica {
        node_id: String,
        owner_region: String,
    },
    ZeroLocalWriteQuorum,
    ZeroRemoteWriteRegions,
    ZeroRemoteRecoveryQuorum,
    ZeroTargetLsn,
    InsufficientLocalReplicas {
        required: usize,
        available: usize,
        excluded_ineligible_count: usize,
    },
    InsufficientRemoteRegions {
        required: usize,
        available: usize,
        excluded_ineligible_count: usize,
    },
    InsufficientRemoteReplicas {
        required: usize,
        available: usize,
        excluded_ineligible_count: usize,
    },
    QuorumIntersectionViolated {
        eligible_remote_count: usize,
        remote_write_regions_min: usize,
        remote_recovery_quorum_min: usize,
        minimum_required_recovery_quorum: usize,
        disjoint_write_set: Vec<String>,
        disjoint_recovery_set: Vec<String>,
    },
}

impl fmt::Display for StrictQuorumError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyIdentifier { field } => {
                write!(f, "strict quorum spec has empty {field}")
            }
            Self::DuplicateNodeId { node_id } => {
                write!(f, "duplicate node_id {node_id:?} in strict quorum spec")
            }
            Self::MisplacedLocalReplica {
                node_id,
                expected_region,
                observed_region,
            } => write!(
                f,
                "local replica {node_id:?} belongs to region {observed_region:?}, \
                 expected owner region {expected_region:?}"
            ),
            Self::MisplacedRemoteReplica {
                node_id,
                owner_region,
            } => write!(
                f,
                "remote replica {node_id:?} shares owner region {owner_region:?}"
            ),
            Self::ZeroLocalWriteQuorum => {
                write!(f, "local_write_quorum must be at least 1")
            }
            Self::ZeroRemoteWriteRegions => {
                write!(
                    f,
                    "remote_write_regions_min must be at least 1 for strict durability"
                )
            }
            Self::ZeroRemoteRecoveryQuorum => {
                write!(f, "remote_recovery_quorum_min must be at least 1")
            }
            Self::ZeroTargetLsn => {
                write!(f, "write target_lsn must be at least 1")
            }
            Self::InsufficientLocalReplicas {
                required,
                available,
                excluded_ineligible_count,
            } => write!(
                f,
                "insufficient FullDurable local copies: required {required}, \
                 available {available} (excluded {excluded_ineligible_count} ineligible)"
            ),
            Self::InsufficientRemoteRegions {
                required,
                available,
                excluded_ineligible_count,
            } => write!(
                f,
                "insufficient distinct FullDurable remote regions: required {required}, \
                 available {available} (excluded {excluded_ineligible_count} ineligible)"
            ),
            Self::InsufficientRemoteReplicas {
                required,
                available,
                excluded_ineligible_count,
            } => write!(
                f,
                "insufficient FullDurable remote replicas for recovery quorum: \
                 required {required}, available {available} \
                 (excluded {excluded_ineligible_count} ineligible)"
            ),
            Self::QuorumIntersectionViolated {
                eligible_remote_count,
                remote_write_regions_min,
                remote_recovery_quorum_min,
                minimum_required_recovery_quorum,
                disjoint_write_set,
                disjoint_recovery_set,
            } => write!(
                f,
                "quorum intersection violated for {eligible_remote_count} FullDurable \
                 remote replicas with remote_write_regions_min={remote_write_regions_min} \
                 and remote_recovery_quorum_min={remote_recovery_quorum_min} \
                 (minimum safe recovery quorum is {minimum_required_recovery_quorum}): \
                 write set [{}] does not intersect recovery set [{}]",
                disjoint_write_set.join(", "),
                disjoint_recovery_set.join(", "),
            ),
        }
    }
}

impl std::error::Error for StrictQuorumError {}

impl StrictQuorumSpec {
    /// Returns only `FullDurable` local replicas in `owner_region`.
    pub fn eligible_local_replicas(&self) -> Vec<&ReplicaDescriptor> {
        self.local_replicas
            .iter()
            .filter(|replica| {
                replica.is_strict_data_eligible()
                    && replica.region == self.owner_region
                    && replica.node_id != self.owner_id
            })
            .collect()
    }

    /// Returns only `FullDurable` remote replicas in regions distinct from `owner_region`.
    pub fn eligible_remote_replicas(&self) -> Vec<&ReplicaDescriptor> {
        self.remote_replicas
            .iter()
            .filter(|replica| {
                replica.is_strict_data_eligible()
                    && replica.region != self.owner_region
                    && replica.node_id != self.owner_id
            })
            .collect()
    }

    /// Returns the distinct regions represented by eligible `FullDurable` remote replicas.
    pub fn eligible_remote_regions(&self) -> BTreeSet<&str> {
        self.eligible_remote_replicas()
            .into_iter()
            .map(|replica| replica.region.as_str())
            .collect()
    }

    /// Computes the minimum `remote_recovery_quorum_min` guaranteed to intersect
    /// every permitted remote write set satisfying `remote_write_regions_min`.
    pub fn minimum_safe_remote_recovery_quorum(&self) -> Result<usize, StrictQuorumError> {
        let eligible_remote = self.eligible_remote_replicas();
        let excluded_remote = self
            .remote_replicas
            .len()
            .saturating_sub(eligible_remote.len());
        if self.remote_write_regions_min == 0 {
            return Err(StrictQuorumError::ZeroRemoteWriteRegions);
        }
        let distinct_regions = distinct_region_count(&eligible_remote);
        if self.remote_write_regions_min > distinct_regions {
            return Err(StrictQuorumError::InsufficientRemoteRegions {
                required: self.remote_write_regions_min,
                available: distinct_regions,
                excluded_ineligible_count: excluded_remote,
            });
        }
        // Every allowed remote write set W touches at least `w` distinct regions,
        // so |W| >= w, and any w-element choice of 1 replica from each of w
        // distinct regions is a valid write set. A recovery set R of size r fails
        // to intersect some valid W iff |complement(R)| = N - r >= w.
        // Thus r >= N - w + 1 is necessary and sufficient.
        let min_r = (eligible_remote.len() - self.remote_write_regions_min) + 1;
        assert!(
            (1..=eligible_remote.len()).contains(&min_r),
            "invariant: minimum safe recovery quorum is bounded by eligible remote replicas"
        );
        Ok(min_r)
    }

    /// Validates identifiers, replica placement, durability-class eligibility,
    /// quorum bounds, and the remote write/recovery quorum intersection invariant.
    pub fn validate(&self) -> Result<(), StrictQuorumError> {
        self.validate_identities_and_regions()?;
        self.validate_local_quorum()?;
        self.verify_quorum_intersection()
    }

    /// Proves mathematically (and by exhaustive subset verification for up to
    /// [`EXHAUSTIVE_VERIFICATION_MAX_REPLICAS`] eligible remote replicas) that
    /// every remote recovery set of size `remote_recovery_quorum_min` intersects
    /// every allowed remote write set satisfying `remote_write_regions_min`.
    pub fn verify_quorum_intersection(&self) -> Result<(), StrictQuorumError> {
        let mut eligible_remote = self.eligible_remote_replicas();
        eligible_remote.sort_by(|left, right| {
            left.region
                .cmp(&right.region)
                .then_with(|| left.node_id.cmp(&right.node_id))
        });

        let mut seen_remote_ids = BTreeSet::new();
        for replica in &eligible_remote {
            if !seen_remote_ids.insert(replica.node_id.as_str()) {
                return Err(StrictQuorumError::DuplicateNodeId {
                    node_id: replica.node_id.clone(),
                });
            }
        }

        let excluded_remote = self
            .remote_replicas
            .len()
            .saturating_sub(eligible_remote.len());
        if self.remote_write_regions_min == 0 {
            return Err(StrictQuorumError::ZeroRemoteWriteRegions);
        }
        if self.remote_recovery_quorum_min == 0 {
            return Err(StrictQuorumError::ZeroRemoteRecoveryQuorum);
        }
        let distinct_regions = distinct_region_count(&eligible_remote);
        if self.remote_write_regions_min > distinct_regions {
            return Err(StrictQuorumError::InsufficientRemoteRegions {
                required: self.remote_write_regions_min,
                available: distinct_regions,
                excluded_ineligible_count: excluded_remote,
            });
        }
        let remote_count = eligible_remote.len();
        if self.remote_recovery_quorum_min > remote_count {
            return Err(StrictQuorumError::InsufficientRemoteReplicas {
                required: self.remote_recovery_quorum_min,
                available: remote_count,
                excluded_ineligible_count: excluded_remote,
            });
        }

        let min_required_r = (remote_count - self.remote_write_regions_min) + 1;
        let analytical_valid = self.remote_recovery_quorum_min >= min_required_r;

        if remote_count <= EXHAUSTIVE_VERIFICATION_MAX_REPLICAS {
            let counterexample = exhaustive_find_disjoint_sets(
                &eligible_remote,
                self.remote_write_regions_min,
                self.remote_recovery_quorum_min,
            );
            if analytical_valid {
                assert!(
                    counterexample.is_none(),
                    "invariant: analytical proof and exhaustive check must agree"
                );
                return Ok(());
            }
            let (disjoint_write_set, disjoint_recovery_set) = counterexample.expect(
                "invariant: analytical violation must produce an exhaustive counterexample",
            );
            return Err(StrictQuorumError::QuorumIntersectionViolated {
                eligible_remote_count: remote_count,
                remote_write_regions_min: self.remote_write_regions_min,
                remote_recovery_quorum_min: self.remote_recovery_quorum_min,
                minimum_required_recovery_quorum: min_required_r,
                disjoint_write_set,
                disjoint_recovery_set,
            });
        }

        if analytical_valid {
            return Ok(());
        }

        let (disjoint_write_set, disjoint_recovery_set) = construct_disjoint_counterexample(
            &eligible_remote,
            self.remote_write_regions_min,
            self.remote_recovery_quorum_min,
        );
        Err(StrictQuorumError::QuorumIntersectionViolated {
            eligible_remote_count: remote_count,
            remote_write_regions_min: self.remote_write_regions_min,
            remote_recovery_quorum_min: self.remote_recovery_quorum_min,
            minimum_required_recovery_quorum: min_required_r,
            disjoint_write_set,
            disjoint_recovery_set,
        })
    }

    /// Returns `true` when `reachable_eligible_ids` covers at least
    /// `remote_recovery_quorum_min` eligible `FullDurable` remote replicas.
    pub fn satisfies_remote_recovery_quorum(
        &self,
        reachable_eligible_ids: &BTreeSet<String>,
    ) -> bool {
        let reached = self
            .eligible_remote_replicas()
            .into_iter()
            .filter(|replica| reachable_eligible_ids.contains(replica.node_id.as_str()))
            .count();
        reached >= self.remote_recovery_quorum_min
    }

    /// Starts tracking per-replica durable ACKs for a strict write at `target_lsn`.
    pub fn track_write(&self, target_lsn: u64) -> Result<WriteAckProgress, StrictQuorumError> {
        WriteAckProgress::new(self.clone(), target_lsn)
    }

    fn validate_identities_and_regions(&self) -> Result<(), StrictQuorumError> {
        if self.owner_id.trim().is_empty() {
            return Err(StrictQuorumError::EmptyIdentifier { field: "owner_id" });
        }
        if self.owner_region.trim().is_empty() {
            return Err(StrictQuorumError::EmptyIdentifier {
                field: "owner_region",
            });
        }
        let mut seen_nodes = BTreeSet::new();
        seen_nodes.insert(self.owner_id.as_str());

        for replica in &self.local_replicas {
            validate_replica_fields(replica)?;
            if !seen_nodes.insert(replica.node_id.as_str()) {
                return Err(StrictQuorumError::DuplicateNodeId {
                    node_id: replica.node_id.clone(),
                });
            }
            if replica.region != self.owner_region {
                return Err(StrictQuorumError::MisplacedLocalReplica {
                    node_id: replica.node_id.clone(),
                    expected_region: self.owner_region.clone(),
                    observed_region: replica.region.clone(),
                });
            }
        }

        for replica in &self.remote_replicas {
            validate_replica_fields(replica)?;
            if !seen_nodes.insert(replica.node_id.as_str()) {
                return Err(StrictQuorumError::DuplicateNodeId {
                    node_id: replica.node_id.clone(),
                });
            }
            if replica.region == self.owner_region {
                return Err(StrictQuorumError::MisplacedRemoteReplica {
                    node_id: replica.node_id.clone(),
                    owner_region: self.owner_region.clone(),
                });
            }
        }
        Ok(())
    }

    fn validate_local_quorum(&self) -> Result<(), StrictQuorumError> {
        if self.local_write_quorum == 0 {
            return Err(StrictQuorumError::ZeroLocalWriteQuorum);
        }
        let eligible_local = self.eligible_local_replicas();
        let excluded_local = self
            .local_replicas
            .len()
            .saturating_sub(eligible_local.len());
        let available_local = 1usize.saturating_add(eligible_local.len());
        if self.local_write_quorum > available_local {
            return Err(StrictQuorumError::InsufficientLocalReplicas {
                required: self.local_write_quorum,
                available: available_local,
                excluded_ineligible_count: excluded_local,
            });
        }
        Ok(())
    }

    fn lookup_replica(&self, node_id: &str) -> Option<&ReplicaDescriptor> {
        self.local_replicas
            .iter()
            .chain(self.remote_replicas.iter())
            .find(|replica| replica.node_id == node_id)
    }
}

/// Joint consensus membership quorum specification ($C_{old,new}$).
///
/// During membership transitions, a strict write succeeds only when **both**
/// `old_spec` and `new_spec` write quorums are satisfied, and recovery succeeds
/// only when **both** `old_spec` and `new_spec` recovery quorums are met.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JointQuorumSpec {
    pub old_spec: StrictQuorumSpec,
    pub new_spec: StrictQuorumSpec,
}

impl JointQuorumSpec {
    pub fn validate(&self) -> Result<(), StrictQuorumError> {
        self.old_spec.validate()?;
        self.new_spec.validate()?;
        Ok(())
    }

    pub fn satisfies_remote_recovery_quorum(
        &self,
        reachable_eligible_ids: &BTreeSet<String>,
    ) -> bool {
        self.old_spec
            .satisfies_remote_recovery_quorum(reachable_eligible_ids)
            && self
                .new_spec
                .satisfies_remote_recovery_quorum(reachable_eligible_ids)
    }

    /// Starts tracking per-replica durable ACKs for a joint-config strict write.
    pub fn track_write(&self, target_lsn: u64) -> Result<WriteAckProgress, StrictQuorumError> {
        WriteAckProgress::new_joint(self.clone(), target_lsn)
    }
}

/// Outcome of recording a durable ACK into [`WriteAckProgress`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AckRecordOutcome {
    Accepted,
    IgnoredIneligibleClass {
        node_id: String,
        durability_class: ReplicaDurabilityClass,
    },
    IgnoredBelowTargetLsn {
        node_id: String,
        target_lsn: u64,
        observed_lsn: u64,
    },
    IgnoredUnknownReplica {
        node_id: String,
    },
    IgnoredConfiguredIneligible {
        node_id: String,
        configured_class: ReplicaDurabilityClass,
    },
}

/// Strict write durability evaluation state.
///
/// Strict writes never fall back to async mode and never confirm on a local
/// region majority alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteDurabilityDecision {
    Pending,
    ConfirmedStrict,
    Impossible { reason: String },
}

/// Tracks owner local fsync and per-replica gap-free durable ACKs for one strict
/// cross-region write (under either a single [`StrictQuorumSpec`] or a
/// [`JointQuorumSpec`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteAckProgress {
    target_lsn: u64,
    old_spec: StrictQuorumSpec,
    new_spec: Option<StrictQuorumSpec>,
    pub owner_local_durable: bool,
    owner_failure_reason: Option<String>,
    acked_replicas: BTreeMap<String, u64>,
    failed_replicas: BTreeMap<String, String>,
}

impl WriteAckProgress {
    /// Creates a write ACK tracker for a single [`StrictQuorumSpec`].
    pub fn new(spec: StrictQuorumSpec, target_lsn: u64) -> Result<Self, StrictQuorumError> {
        if target_lsn == 0 {
            return Err(StrictQuorumError::ZeroTargetLsn);
        }
        spec.validate()?;
        Ok(Self {
            target_lsn,
            old_spec: spec,
            new_spec: None,
            owner_local_durable: false,
            owner_failure_reason: None,
            acked_replicas: BTreeMap::new(),
            failed_replicas: BTreeMap::new(),
        })
    }

    /// Creates a write ACK tracker for a joint membership [`JointQuorumSpec`].
    pub fn new_joint(joint: JointQuorumSpec, target_lsn: u64) -> Result<Self, StrictQuorumError> {
        if target_lsn == 0 {
            return Err(StrictQuorumError::ZeroTargetLsn);
        }
        joint.validate()?;
        Ok(Self {
            target_lsn,
            old_spec: joint.old_spec,
            new_spec: Some(joint.new_spec),
            owner_local_durable: false,
            owner_failure_reason: None,
            acked_replicas: BTreeMap::new(),
            failed_replicas: BTreeMap::new(),
        })
    }

    pub fn target_lsn(&self) -> u64 {
        self.target_lsn
    }

    /// Records the owner's local WAL fsync position.
    pub fn record_owner_local_durable(&mut self, gap_free_durable_lsn: u64) -> AckRecordOutcome {
        if gap_free_durable_lsn < self.target_lsn {
            return AckRecordOutcome::IgnoredBelowTargetLsn {
                node_id: self.old_spec.owner_id.clone(),
                target_lsn: self.target_lsn,
                observed_lsn: gap_free_durable_lsn,
            };
        }
        self.owner_local_durable = true;
        AckRecordOutcome::Accepted
    }

    /// Marks the owner's local fsync as permanently failed for this write attempt.
    pub fn record_owner_failure(&mut self, reason: impl Into<String>) {
        self.owner_failure_reason = Some(reason.into());
    }

    /// Records a gap-free durable ACK from `node_id`.
    ///
    /// Non-`FullDurable` classes, unknown replicas, replicas configured as
    /// non-`FullDurable` in every active spec, and ACKs below `target_lsn` are
    /// explicitly rejected/ignored.
    pub fn record_ack(
        &mut self,
        node_id: &str,
        durability_class: ReplicaDurabilityClass,
        gap_free_durable_lsn: u64,
    ) -> AckRecordOutcome {
        if !durability_class.is_strict_data_eligible() {
            return AckRecordOutcome::IgnoredIneligibleClass {
                node_id: node_id.to_owned(),
                durability_class,
            };
        }
        if gap_free_durable_lsn < self.target_lsn {
            return AckRecordOutcome::IgnoredBelowTargetLsn {
                node_id: node_id.to_owned(),
                target_lsn: self.target_lsn,
                observed_lsn: gap_free_durable_lsn,
            };
        }
        if node_id == self.old_spec.owner_id {
            self.owner_local_durable = true;
            return AckRecordOutcome::Accepted;
        }

        let is_new_owner = self
            .new_spec
            .as_ref()
            .is_some_and(|spec| spec.owner_id == node_id);
        let old_match = self.old_spec.lookup_replica(node_id);
        let new_match = self
            .new_spec
            .as_ref()
            .and_then(|spec| spec.lookup_replica(node_id));

        if !is_new_owner && old_match.is_none() && new_match.is_none() {
            return AckRecordOutcome::IgnoredUnknownReplica {
                node_id: node_id.to_owned(),
            };
        }

        let eligible_in_any_spec = is_new_owner
            || old_match.is_some_and(ReplicaDescriptor::is_strict_data_eligible)
            || new_match.is_some_and(ReplicaDescriptor::is_strict_data_eligible);
        if !eligible_in_any_spec {
            let configured_class = old_match
                .or(new_match)
                .expect("invariant: matched replica descriptor must exist")
                .durability_class;
            return AckRecordOutcome::IgnoredConfiguredIneligible {
                node_id: node_id.to_owned(),
                configured_class,
            };
        }

        self.acked_replicas
            .entry(node_id.to_owned())
            .and_modify(|prev| {
                if gap_free_durable_lsn > *prev {
                    *prev = gap_free_durable_lsn;
                }
            })
            .or_insert(gap_free_durable_lsn);
        AckRecordOutcome::Accepted
    }

    /// Marks `node_id` as failed/disconnected for this write attempt.
    pub fn record_replica_failure(&mut self, node_id: &str, reason: impl Into<String>) {
        if node_id == self.old_spec.owner_id {
            self.owner_failure_reason = Some(reason.into());
            return;
        }
        self.failed_replicas
            .insert(node_id.to_owned(), reason.into());
    }

    /// Evaluates whether the strict write is `Pending`, `ConfirmedStrict`, or
    /// `Impossible` (fail-closed, never downgrading to local or async).
    pub fn evaluate(&self) -> WriteDurabilityDecision {
        let old_decision = self.evaluate_single(&self.old_spec, "active");
        let Some(new_spec) = &self.new_spec else {
            return old_decision;
        };
        let new_decision = self.evaluate_single(new_spec, "joint_new");
        match (old_decision, new_decision) {
            (WriteDurabilityDecision::Impossible { reason }, _)
            | (_, WriteDurabilityDecision::Impossible { reason }) => {
                WriteDurabilityDecision::Impossible { reason }
            }
            (
                WriteDurabilityDecision::ConfirmedStrict,
                WriteDurabilityDecision::ConfirmedStrict,
            ) => WriteDurabilityDecision::ConfirmedStrict,
            _ => WriteDurabilityDecision::Pending,
        }
    }

    fn evaluate_single(&self, spec: &StrictQuorumSpec, label: &str) -> WriteDurabilityDecision {
        let (owner_durable, owner_failed_reason) = if spec.owner_id == self.old_spec.owner_id {
            (
                self.owner_local_durable,
                self.owner_failure_reason.as_deref(),
            )
        } else {
            let durable = self.is_acked(&spec.owner_id);
            let failed = if durable {
                None
            } else {
                self.failed_replicas.get(&spec.owner_id).map(String::as_str)
            };
            (durable, failed)
        };

        if let (false, Some(reason)) = (owner_durable, owner_failed_reason) {
            return WriteDurabilityDecision::Impossible {
                reason: format!(
                    "{label} spec owner {:?} local durability failed: {reason}",
                    spec.owner_id
                ),
            };
        }

        let eligible_local = spec.eligible_local_replicas();
        let acked_local_replicas = eligible_local
            .iter()
            .filter(|replica| self.is_acked(&replica.node_id))
            .count();
        let local_durable_count = usize::from(owner_durable) + acked_local_replicas;
        let possible_local_replicas = eligible_local
            .iter()
            .filter(|replica| self.is_acked(&replica.node_id) || !self.is_failed(&replica.node_id))
            .count();
        let max_possible_local = 1 + possible_local_replicas;
        if max_possible_local < spec.local_write_quorum {
            return WriteDurabilityDecision::Impossible {
                reason: format!(
                    "{label} spec cannot reach local_write_quorum {}: \
                     at most {max_possible_local} FullDurable local copies remain",
                    spec.local_write_quorum
                ),
            };
        }

        let eligible_remote = spec.eligible_remote_replicas();
        let acked_remote_regions: BTreeSet<&str> = eligible_remote
            .iter()
            .filter(|replica| self.is_acked(&replica.node_id))
            .map(|replica| replica.region.as_str())
            .collect();
        let possible_remote_regions: BTreeSet<&str> = eligible_remote
            .iter()
            .filter(|replica| self.is_acked(&replica.node_id) || !self.is_failed(&replica.node_id))
            .map(|replica| replica.region.as_str())
            .collect();
        if possible_remote_regions.len() < spec.remote_write_regions_min {
            return WriteDurabilityDecision::Impossible {
                reason: format!(
                    "{label} spec cannot reach remote_write_regions_min {}: \
                     only {} FullDurable remote region(s) remain reachable",
                    spec.remote_write_regions_min,
                    possible_remote_regions.len()
                ),
            };
        }

        if owner_durable
            && local_durable_count >= spec.local_write_quorum
            && acked_remote_regions.len() >= spec.remote_write_regions_min
        {
            return WriteDurabilityDecision::ConfirmedStrict;
        }
        WriteDurabilityDecision::Pending
    }

    fn is_acked(&self, node_id: &str) -> bool {
        self.acked_replicas
            .get(node_id)
            .is_some_and(|&lsn| lsn >= self.target_lsn)
    }

    fn is_failed(&self, node_id: &str) -> bool {
        self.failed_replicas.contains_key(node_id)
    }
}

fn validate_replica_fields(replica: &ReplicaDescriptor) -> Result<(), StrictQuorumError> {
    if replica.node_id.trim().is_empty() {
        return Err(StrictQuorumError::EmptyIdentifier { field: "node_id" });
    }
    if replica.region.trim().is_empty() {
        return Err(StrictQuorumError::EmptyIdentifier { field: "region" });
    }
    Ok(())
}

fn distinct_region_count(replicas: &[&ReplicaDescriptor]) -> usize {
    let regions: BTreeSet<&str> = replicas
        .iter()
        .map(|replica| replica.region.as_str())
        .collect();
    regions.len()
}

fn exhaustive_find_disjoint_sets(
    eligible_remote: &[&ReplicaDescriptor],
    remote_write_regions_min: usize,
    remote_recovery_quorum_min: usize,
) -> Option<(Vec<String>, Vec<String>)> {
    let replica_count = eligible_remote.len();
    assert!(
        replica_count <= EXHAUSTIVE_VERIFICATION_MAX_REPLICAS,
        "invariant: exhaustive verification bounded to {EXHAUSTIVE_VERIFICATION_MAX_REPLICAS}"
    );

    let mut region_masks_map: BTreeMap<&str, u32> = BTreeMap::new();
    for (idx, replica) in eligible_remote.iter().enumerate() {
        let bit = 1u32 << u32::try_from(idx).expect("invariant: idx <= 16 fits u32");
        region_masks_map
            .entry(replica.region.as_str())
            .and_modify(|mask| *mask |= bit)
            .or_insert(bit);
    }
    let region_masks: Vec<u32> = region_masks_map.into_values().collect();
    let count_u32 = u32::try_from(replica_count).expect("invariant: replica_count <= 16 fits u32");
    let all_mask: u32 = (1u32 << count_u32) - 1;
    let recovery_target_ones =
        u32::try_from(remote_recovery_quorum_min).expect("invariant: quorum <= 16 fits u32");

    for recovery_mask in 0u32..=all_mask {
        if recovery_mask.count_ones() != recovery_target_ones {
            continue;
        }
        let complement_mask = all_mask ^ recovery_mask;
        let uncovered_region_masks: Vec<u32> = region_masks
            .iter()
            .copied()
            .filter(|&region_mask| (complement_mask & region_mask) != 0)
            .collect();
        if uncovered_region_masks.len() >= remote_write_regions_min {
            let mut disjoint_write_set = Vec::with_capacity(remote_write_regions_min);
            for region_mask in uncovered_region_masks
                .into_iter()
                .take(remote_write_regions_min)
            {
                let first_bit = (complement_mask & region_mask).trailing_zeros();
                let replica_idx =
                    usize::try_from(first_bit).expect("invariant: bit index <= 16 fits usize");
                disjoint_write_set.push(eligible_remote[replica_idx].node_id.clone());
            }
            let mut disjoint_recovery_set = Vec::with_capacity(remote_recovery_quorum_min);
            for (idx, replica) in eligible_remote.iter().enumerate() {
                let bit = 1u32 << u32::try_from(idx).expect("invariant: idx <= 16 fits u32");
                if (recovery_mask & bit) != 0 {
                    disjoint_recovery_set.push(replica.node_id.clone());
                }
            }
            assert_eq!(
                disjoint_write_set.len(),
                remote_write_regions_min,
                "invariant: counterexample write set covers remote_write_regions_min"
            );
            assert_eq!(
                disjoint_recovery_set.len(),
                remote_recovery_quorum_min,
                "invariant: counterexample recovery set size matches remote_recovery_quorum_min"
            );
            assert!(
                disjoint_write_set
                    .iter()
                    .all(|id| !disjoint_recovery_set.contains(id)),
                "invariant: counterexample write and recovery sets must be disjoint"
            );
            return Some((disjoint_write_set, disjoint_recovery_set));
        }
    }
    None
}

fn construct_disjoint_counterexample(
    eligible_remote: &[&ReplicaDescriptor],
    remote_write_regions_min: usize,
    remote_recovery_quorum_min: usize,
) -> (Vec<String>, Vec<String>) {
    let mut picked_regions: BTreeSet<&str> = BTreeSet::new();
    let mut write_set_ids: BTreeSet<&str> = BTreeSet::new();
    let mut disjoint_write_set = Vec::with_capacity(remote_write_regions_min);

    for replica in eligible_remote {
        if disjoint_write_set.len() == remote_write_regions_min {
            break;
        }
        if picked_regions.insert(replica.region.as_str()) {
            write_set_ids.insert(replica.node_id.as_str());
            disjoint_write_set.push(replica.node_id.clone());
        }
    }

    let disjoint_recovery_set: Vec<String> = eligible_remote
        .iter()
        .filter(|replica| !write_set_ids.contains(replica.node_id.as_str()))
        .take(remote_recovery_quorum_min)
        .map(|replica| replica.node_id.clone())
        .collect();

    assert_eq!(
        disjoint_write_set.len(),
        remote_write_regions_min,
        "invariant: analytical counterexample write set covers remote_write_regions_min"
    );
    assert_eq!(
        disjoint_recovery_set.len(),
        remote_recovery_quorum_min,
        "invariant: analytical counterexample recovery set size matches quorum"
    );
    assert!(
        disjoint_write_set
            .iter()
            .all(|id| !disjoint_recovery_set.contains(id)),
        "invariant: analytical counterexample sets must be disjoint"
    );
    (disjoint_write_set, disjoint_recovery_set)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replica(
        node_id: &str,
        region: &str,
        durability_class: ReplicaDurabilityClass,
    ) -> ReplicaDescriptor {
        ReplicaDescriptor::new(node_id, region, durability_class)
    }

    fn three_region_spec() -> StrictQuorumSpec {
        StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![
                replica("a2", "region-a", ReplicaDurabilityClass::FullDurable),
                replica("a3", "region-a", ReplicaDurabilityClass::FullDurable),
            ],
            remote_replicas: vec![
                replica("b1", "region-b", ReplicaDurabilityClass::FullDurable),
                replica("c1", "region-c", ReplicaDurabilityClass::FullDurable),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        }
    }

    #[test]
    fn local_majority_alone_never_confirms_strict_write_without_remote_full_durable_ack() {
        let spec = three_region_spec();
        assert_eq!(spec.validate(), Ok(()));

        let mut progress = spec
            .track_write(42)
            .expect("invariant: valid spec tracks write");

        // All 3/3 copies in owner region-a become durable.
        assert_eq!(
            progress.record_owner_local_durable(42),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.record_ack("a2", ReplicaDurabilityClass::FullDurable, 42),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.record_ack("a3", ReplicaDurabilityClass::FullDurable, 42),
            AckRecordOutcome::Accepted
        );

        // Zero remote FullDurable regions ACKed -> MUST stay Pending!
        assert_eq!(progress.evaluate(), WriteDurabilityDecision::Pending);

        // A remote ACK below target_lsn (41 < 42) must be ignored.
        assert_eq!(
            progress.record_ack("b1", ReplicaDurabilityClass::FullDurable, 41),
            AckRecordOutcome::IgnoredBelowTargetLsn {
                node_id: "b1".to_owned(),
                target_lsn: 42,
                observed_lsn: 41,
            }
        );
        assert_eq!(progress.evaluate(), WriteDurabilityDecision::Pending);

        // Once remote FullDurable b1 ACKs LSN 42, strict durability is confirmed.
        assert_eq!(
            progress.record_ack("b1", ReplicaDurabilityClass::FullDurable, 42),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.evaluate(),
            WriteDurabilityDecision::ConfirmedStrict
        );
    }

    #[test]
    fn ineligible_remote_durability_classes_never_satisfy_strict_quorum_or_validation() {
        let ineligible_classes = [
            ReplicaDurabilityClass::Witness,
            ReplicaDurabilityClass::Archive,
            ReplicaDurabilityClass::Relay,
            ReplicaDurabilityClass::InMemory,
            ReplicaDurabilityClass::AsyncWal,
        ];

        for class in ineligible_classes {
            assert!(!class.is_strict_data_eligible());

            // Spec whose only remote replica is ineligible must fail validation.
            let invalid_spec = StrictQuorumSpec {
                owner_id: "a1".to_owned(),
                owner_region: "region-a".to_owned(),
                local_replicas: vec![replica(
                    "a2",
                    "region-a",
                    ReplicaDurabilityClass::FullDurable,
                )],
                remote_replicas: vec![replica("r1", "region-b", class)],
                local_write_quorum: 2,
                remote_write_regions_min: 1,
                remote_recovery_quorum_min: 1,
            };
            assert_eq!(
                invalid_spec.validate(),
                Err(StrictQuorumError::InsufficientRemoteRegions {
                    required: 1,
                    available: 0,
                    excluded_ineligible_count: 1,
                })
            );

            // Spec with one eligible remote plus one ineligible remote: ACKs from the
            // ineligible remote (even if spoofed as FullDurable!) never confirm writes.
            let mixed_spec = StrictQuorumSpec {
                owner_id: "a1".to_owned(),
                owner_region: "region-a".to_owned(),
                local_replicas: vec![replica(
                    "a2",
                    "region-a",
                    ReplicaDurabilityClass::FullDurable,
                )],
                remote_replicas: vec![
                    replica("b1", "region-b", ReplicaDurabilityClass::FullDurable),
                    replica("x1", "region-c", class),
                ],
                local_write_quorum: 2,
                remote_write_regions_min: 1,
                remote_recovery_quorum_min: 1,
            };
            assert_eq!(mixed_spec.validate(), Ok(()));

            let mut progress = mixed_spec
                .track_write(10)
                .expect("invariant: mixed spec is valid");
            assert_eq!(
                progress.record_owner_local_durable(10),
                AckRecordOutcome::Accepted
            );
            assert_eq!(
                progress.record_ack("a2", ReplicaDurabilityClass::FullDurable, 10),
                AckRecordOutcome::Accepted
            );
            // Direct ACK with ineligible runtime class ignored.
            assert_eq!(
                progress.record_ack("x1", class, 10),
                AckRecordOutcome::IgnoredIneligibleClass {
                    node_id: "x1".to_owned(),
                    durability_class: class,
                }
            );
            // Spoofed FullDurable ACK for a replica configured as ineligible ignored.
            assert_eq!(
                progress.record_ack("x1", ReplicaDurabilityClass::FullDurable, 10),
                AckRecordOutcome::IgnoredConfiguredIneligible {
                    node_id: "x1".to_owned(),
                    configured_class: class,
                }
            );
            // Runtime downgrade on eligible b1 also ignored.
            assert_eq!(
                progress.record_ack("b1", class, 10),
                AckRecordOutcome::IgnoredIneligibleClass {
                    node_id: "b1".to_owned(),
                    durability_class: class,
                }
            );
            assert_eq!(progress.evaluate(), WriteDurabilityDecision::Pending);
        }
    }

    #[test]
    fn exhaustive_quorum_intersection_catches_invalid_and_accepts_valid_pairs() {
        // 2 remote replicas (B, C) with write=1, recovery=1 -> INVALID (C misses B's write 42).
        let mut bad_two = three_region_spec();
        bad_two.remote_recovery_quorum_min = 1;
        let err = bad_two
            .verify_quorum_intersection()
            .expect_err("invariant: (N=2, w=1, r=1) must violate intersection");
        match err {
            StrictQuorumError::QuorumIntersectionViolated {
                eligible_remote_count,
                remote_write_regions_min,
                remote_recovery_quorum_min,
                minimum_required_recovery_quorum,
                disjoint_write_set,
                disjoint_recovery_set,
            } => {
                assert_eq!(eligible_remote_count, 2);
                assert_eq!(remote_write_regions_min, 1);
                assert_eq!(remote_recovery_quorum_min, 1);
                assert_eq!(minimum_required_recovery_quorum, 2);
                assert_eq!(disjoint_write_set.len(), 1);
                assert_eq!(disjoint_recovery_set.len(), 1);
                assert_ne!(disjoint_write_set[0], disjoint_recovery_set[0]);
            }
            other => panic!("unexpected error variant: {other:?}"),
        }

        // Fixing recovery=2 makes (N=2, w=1, r=2) VALID.
        let good_two = three_region_spec();
        assert_eq!(good_two.minimum_safe_remote_recovery_quorum(), Ok(2));
        assert_eq!(good_two.verify_quorum_intersection(), Ok(()));

        // 3 remote regions (B, C, D) with 1 replica each:
        // write=2, recovery=2 -> VALID (every pair intersects every pair).
        // write=2, recovery=1 -> INVALID (D alone misses {B, C}).
        let valid_three_remote = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![replica(
                "a2",
                "region-a",
                ReplicaDurabilityClass::FullDurable,
            )],
            remote_replicas: vec![
                replica("b1", "region-b", ReplicaDurabilityClass::FullDurable),
                replica("c1", "region-c", ReplicaDurabilityClass::FullDurable),
                replica("d1", "region-d", ReplicaDurabilityClass::FullDurable),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 2,
            remote_recovery_quorum_min: 2,
        };
        assert_eq!(valid_three_remote.verify_quorum_intersection(), Ok(()));

        let mut invalid_three_remote = valid_three_remote;
        invalid_three_remote.remote_recovery_quorum_min = 1;
        assert!(matches!(
            invalid_three_remote.verify_quorum_intersection(),
            Err(StrictQuorumError::QuorumIntersectionViolated {
                minimum_required_recovery_quorum: 2,
                ..
            })
        ));

        // Unbalanced regions: B has {b1, b2}, C has {c1}, D has {d1} (N=4), w=2.
        // r=2 is INVALID because R={b1, c1} misses W={b2, d1}; r=3 is VALID!
        let mut unbalanced = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![replica(
                "a2",
                "region-a",
                ReplicaDurabilityClass::FullDurable,
            )],
            remote_replicas: vec![
                replica("b1", "region-b", ReplicaDurabilityClass::FullDurable),
                replica("b2", "region-b", ReplicaDurabilityClass::FullDurable),
                replica("c1", "region-c", ReplicaDurabilityClass::FullDurable),
                replica("d1", "region-d", ReplicaDurabilityClass::FullDurable),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 2,
            remote_recovery_quorum_min: 2,
        };
        assert!(matches!(
            unbalanced.verify_quorum_intersection(),
            Err(StrictQuorumError::QuorumIntersectionViolated {
                minimum_required_recovery_quorum: 3,
                ..
            })
        ));
        unbalanced.remote_recovery_quorum_min = 3;
        assert_eq!(unbalanced.verify_quorum_intersection(), Ok(()));

        // Large topology (> 16 remote replicas) exercises analytical proof path.
        let mut large_remotes = Vec::with_capacity(18);
        for idx in 1u32..=18u32 {
            large_remotes.push(replica(
                &format!("r-{idx}"),
                &format!("region-{idx}"),
                ReplicaDurabilityClass::FullDurable,
            ));
        }
        let mut large_spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![replica(
                "a2",
                "region-a",
                ReplicaDurabilityClass::FullDurable,
            )],
            remote_replicas: large_remotes,
            local_write_quorum: 2,
            remote_write_regions_min: 2,
            remote_recovery_quorum_min: 16,
        };
        assert!(matches!(
            large_spec.verify_quorum_intersection(),
            Err(StrictQuorumError::QuorumIntersectionViolated {
                minimum_required_recovery_quorum: 17,
                ..
            })
        ));
        large_spec.remote_recovery_quorum_min = 17;
        assert_eq!(large_spec.verify_quorum_intersection(), Ok(()));
    }

    #[test]
    fn joint_membership_transition_requires_both_old_and_new_write_and_recovery_quorums() {
        let old_spec = three_region_spec(); // remote: {b1, c1}, w=1, r=2
        let new_spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![
                replica("a2", "region-a", ReplicaDurabilityClass::FullDurable),
                replica("a3", "region-a", ReplicaDurabilityClass::FullDurable),
            ],
            remote_replicas: vec![
                replica("c1", "region-c", ReplicaDurabilityClass::FullDurable),
                replica("d1", "region-d", ReplicaDurabilityClass::FullDurable),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };
        let joint = JointQuorumSpec { old_spec, new_spec };
        assert_eq!(joint.validate(), Ok(()));

        // Write progress: b1 alone satisfies old_spec but NOT new_spec -> Pending.
        let mut progress = joint
            .track_write(77)
            .expect("invariant: valid joint spec tracks write");
        assert_eq!(
            progress.record_owner_local_durable(77),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.record_ack("a2", ReplicaDurabilityClass::FullDurable, 77),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.record_ack("b1", ReplicaDurabilityClass::FullDurable, 77),
            AckRecordOutcome::Accepted
        );
        assert_eq!(progress.evaluate(), WriteDurabilityDecision::Pending);

        // Once d1 also ACKs, BOTH old_spec (b1) and new_spec (d1) are satisfied.
        assert_eq!(
            progress.record_ack("d1", ReplicaDurabilityClass::FullDurable, 77),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.evaluate(),
            WriteDurabilityDecision::ConfirmedStrict
        );

        // Recovery quorum during C_old,new requires BOTH {b1, c1} AND {c1, d1} -> {b1, c1, d1}.
        let only_old: BTreeSet<String> = ["b1".to_owned(), "c1".to_owned()].into_iter().collect();
        let only_new: BTreeSet<String> = ["c1".to_owned(), "d1".to_owned()].into_iter().collect();
        let both: BTreeSet<String> = ["b1".to_owned(), "c1".to_owned(), "d1".to_owned()]
            .into_iter()
            .collect();
        assert!(!joint.satisfies_remote_recovery_quorum(&only_old));
        assert!(!joint.satisfies_remote_recovery_quorum(&only_new));
        assert!(joint.satisfies_remote_recovery_quorum(&both));
    }

    #[test]
    fn strict_write_quorum_fails_closed_when_remote_region_killed_despite_local_majority() {
        let spec = three_region_spec();
        let mut progress = spec
            .track_write(99)
            .expect("invariant: valid spec tracks write");

        // All 3/3 local copies in region-a fsync cleanly.
        assert_eq!(
            progress.record_owner_local_durable(99),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.record_ack("a2", ReplicaDurabilityClass::FullDurable, 99),
            AckRecordOutcome::Accepted
        );
        assert_eq!(
            progress.record_ack("a3", ReplicaDurabilityClass::FullDurable, 99),
            AckRecordOutcome::Accepted
        );

        // Kill remote region-b: region-c is still reachable, so still Pending.
        progress.record_replica_failure("b1", "region-b killed");
        assert_eq!(progress.evaluate(), WriteDurabilityDecision::Pending);

        // Kill remote region-c as well: zero FullDurable remote regions remain.
        // Must fail closed with Impossible — never confirm on 3/3 local majority!
        progress.record_replica_failure("c1", "region-c killed");
        assert!(matches!(
            progress.evaluate(),
            WriteDurabilityDecision::Impossible { .. }
        ));
    }
}
