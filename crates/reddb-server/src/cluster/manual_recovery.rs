//! Manual cross-region recovery orchestrator for strict durability ranges
//! (ADR 0089 Step 4 Increment 1).
//!
//! Decoupled from gRPC via [`RecoveryProbeClient`], this state machine freshly
//! probes every eligible surviving `FullDurable` remote replica, proves recovery
//! quorum intersection (across both old and joint-new specs when applicable),
//! discovers the highest committed prefix, emits a [`TailCopyDirective`] when
//! the chosen successor lags behind the donor, and builds a fenced [`EpochSeal`].

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use super::strict_durability::{ReplicaDurabilityClass, StrictQuorumError, StrictQuorumSpec};

/// Fresh cursor state reported by one remote replica during manual recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaCursorProbe {
    pub node_id: String,
    pub region: String,
    pub durability_class: ReplicaDurabilityClass,
    pub epoch: u64,
    pub term: u64,
    pub durable_lsn: u64,
    pub applied_lsn: u64,
    pub known_committed_lsn: u64,
    pub tail_hash_blake3: [u8; 32],
    pub gap_free: bool,
}

/// Transport-agnostic probe interface used to fetch fresh durable cursors from
/// surviving replicas (never trusting cached heartbeats).
pub trait RecoveryProbeClient {
    fn probe_replica(&self, node_id: &str, range_id: u64) -> Result<ReplicaCursorProbe, String>;
}

/// Fenced epoch seal produced after proving recovery quorum intersection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochSeal {
    pub range_id: u64,
    pub old_epoch: u64,
    pub new_epoch: u64,
    pub sealed_lsn: u64,
    pub sealed_term: u64,
    pub sealed_tail_hash_blake3: [u8; 32],
    pub source_node_id: String,
    pub successor_node_id: String,
    pub participating_nodes: Vec<String>,
}

/// WAL tail copy (or local replay) required before the successor may activate
/// in `new_epoch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TailCopyDirective {
    pub from_node_id: String,
    pub to_node_id: String,
    pub after_lsn: u64,
    pub through_lsn: u64,
}

/// One eligible replica that could not contribute to recovery quorum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnreachableReplica {
    pub node_id: String,
    pub region: String,
    pub reason: String,
}

/// Audit evidence captured during manual recovery planning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryEvidence {
    pub probed_nodes: Vec<ReplicaCursorProbe>,
    pub unreachable_nodes: Vec<UnreachableReplica>,
    pub highest_discovered_term: u64,
    pub highest_discovered_lsn: u64,
    pub old_quorum_required: usize,
    pub old_quorum_reached: usize,
    pub joint_new_quorum_required: Option<usize>,
    pub joint_new_quorum_reached: Option<usize>,
    pub recovery_quorum_satisfied: bool,
}

/// Validated, fail-closed manual recovery plan ready for tail copy and epoch sealing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManualRecoveryPlan {
    pub epoch_seal: EpochSeal,
    pub tail_copy_needed: Option<TailCopyDirective>,
    pub evidence: RecoveryEvidence,
}

/// Typed fail-closed rejection returned by [`plan_manual_strict_recovery`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManualRecoveryRejection {
    InvalidQuorumSpec {
        spec_label: &'static str,
        error: StrictQuorumError,
    },
    EpochOverflow {
        old_epoch: u64,
    },
    RecoveryQuorumNotMet {
        required: usize,
        reachable_eligible: usize,
        missing_nodes: Vec<String>,
    },
    IneligibleSuccessor {
        node_id: String,
        reason: String,
    },
    GapDetected {
        node_id: String,
        durable_lsn: u64,
    },
    ConflictingTailHash {
        lsn: u64,
        node_a: String,
        hash_a: [u8; 32],
        node_b: String,
        hash_b: [u8; 32],
    },
    OldEpochMismatch {
        expected: u64,
        observed: u64,
        node_id: String,
    },
    ProbeIdentityMismatch {
        expected_node_id: String,
        observed_node_id: String,
    },
    ProbeRegionMismatch {
        node_id: String,
        expected_region: String,
        observed_region: String,
    },
    InconsistentReplicaCursor {
        node_id: String,
        reason: String,
    },
}

impl fmt::Display for ManualRecoveryRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidQuorumSpec { spec_label, error } => {
                write!(f, "invalid {spec_label} quorum spec: {error}")
            }
            Self::EpochOverflow { old_epoch } => {
                write!(f, "cannot bump ownership epoch past {old_epoch}")
            }
            Self::RecoveryQuorumNotMet {
                required,
                reachable_eligible,
                missing_nodes,
            } => write!(
                f,
                "recovery quorum not met: required {required} FullDurable remote \
                 replicas, reached {reachable_eligible} (missing: {})",
                missing_nodes.join(", ")
            ),
            Self::IneligibleSuccessor { node_id, reason } => {
                write!(f, "ineligible recovery successor {node_id:?}: {reason}")
            }
            Self::GapDetected {
                node_id,
                durable_lsn,
            } => write!(
                f,
                "replica {node_id:?} reported non-gap-free WAL at durable_lsn {durable_lsn}"
            ),
            Self::ConflictingTailHash {
                lsn,
                node_a,
                node_b,
                ..
            } => write!(
                f,
                "conflicting BLAKE3 tail hash at LSN {lsn} between {node_a:?} and {node_b:?}"
            ),
            Self::OldEpochMismatch {
                expected,
                observed,
                node_id,
            } => write!(
                f,
                "replica {node_id:?} reported epoch {observed}, expected old_epoch {expected}"
            ),
            Self::ProbeIdentityMismatch {
                expected_node_id,
                observed_node_id,
            } => write!(
                f,
                "probe for {expected_node_id:?} returned mismatched node_id {observed_node_id:?}"
            ),
            Self::ProbeRegionMismatch {
                node_id,
                expected_region,
                observed_region,
            } => write!(
                f,
                "probe for {node_id:?} reported region {observed_region:?}, \
                 expected {expected_region:?}"
            ),
            Self::InconsistentReplicaCursor { node_id, reason } => {
                write!(f, "inconsistent replica cursor on {node_id:?}: {reason}")
            }
        }
    }
}

impl std::error::Error for ManualRecoveryRejection {}

/// Plans a fail-closed manual cross-region recovery after loss of the owning region.
///
/// Freshly probes every eligible `FullDurable` remote replica in `spec` (and in
/// `joint_new_spec` during membership changes), verifies recovery quorum
/// intersection, detects WAL gaps and conflicting tail hashes, discovers the
/// highest `(term, durable_lsn)` prefix, emits a [`TailCopyDirective`] if the
/// successor needs WAL catch-up or local replay, and builds [`EpochSeal`] for
/// `old_epoch + 1`.
pub fn plan_manual_strict_recovery(
    range_id: u64,
    old_epoch: u64,
    spec: &StrictQuorumSpec,
    joint_new_spec: Option<&StrictQuorumSpec>,
    desired_successor_id: Option<&str>,
    client: &dyn RecoveryProbeClient,
) -> Result<ManualRecoveryPlan, ManualRecoveryRejection> {
    let new_epoch = validate_recovery_specs(old_epoch, spec, joint_new_spec)?;
    let target_spec = joint_new_spec.unwrap_or(spec);
    if let Some(desired_id) = desired_successor_id {
        validate_desired_successor_in_spec(desired_id, target_spec)?;
    }

    let probe_targets = collect_eligible_remote_targets(spec, joint_new_spec)?;
    let (probed_nodes, unreachable_nodes) =
        probe_eligible_remotes(range_id, old_epoch, &probe_targets, client)?;

    let reachable_ids: BTreeSet<String> = probed_nodes
        .iter()
        .map(|probe| probe.node_id.clone())
        .collect();
    let old_quorum_reached = check_spec_recovery_quorum(spec, &reachable_ids)?;
    let joint_new_quorum_reached = match joint_new_spec {
        Some(new_spec) => Some(check_spec_recovery_quorum(new_spec, &reachable_ids)?),
        None => None,
    };

    verify_no_conflicting_tail_hashes(&probed_nodes)?;
    let successor = select_successor(target_spec, desired_successor_id, &probed_nodes)?;
    let highest = select_highest_donor(&probed_nodes, &successor.node_id);
    verify_highest_covers_known_committed(&probed_nodes, highest)?;

    let tail_copy_needed = build_tail_copy_directive(highest, successor);
    let highest_term = highest.term;
    let highest_lsn = highest.durable_lsn;
    let successor_term = successor.term;
    let successor_durable_lsn = successor.durable_lsn;
    let successor_applied_lsn = successor.applied_lsn;
    let participating_nodes: Vec<String> = probed_nodes
        .iter()
        .map(|probe| probe.node_id.clone())
        .collect();

    let epoch_seal = EpochSeal {
        range_id,
        old_epoch,
        new_epoch,
        sealed_lsn: highest_lsn,
        sealed_term: highest_term,
        sealed_tail_hash_blake3: highest.tail_hash_blake3,
        source_node_id: highest.node_id.clone(),
        successor_node_id: successor.node_id.clone(),
        participating_nodes,
    };

    let evidence = RecoveryEvidence {
        probed_nodes,
        unreachable_nodes,
        highest_discovered_term: highest_term,
        highest_discovered_lsn: highest_lsn,
        old_quorum_required: spec.remote_recovery_quorum_min,
        old_quorum_reached,
        joint_new_quorum_required: joint_new_spec
            .map(|new_spec| new_spec.remote_recovery_quorum_min),
        joint_new_quorum_reached,
        recovery_quorum_satisfied: true,
    };

    assert_eq!(
        epoch_seal.new_epoch,
        old_epoch + 1,
        "invariant: epoch seal must advance old_epoch by exactly 1"
    );
    assert!(
        evidence.recovery_quorum_satisfied,
        "invariant: manual recovery plan requires satisfied recovery quorum"
    );
    assert!(
        !epoch_seal.participating_nodes.is_empty(),
        "invariant: epoch seal must include participating recovery replicas"
    );
    if tail_copy_needed.is_none() {
        assert_eq!(
            successor_term, epoch_seal.sealed_term,
            "invariant: successor without tail copy must match sealed term"
        );
        assert_eq!(
            successor_durable_lsn, epoch_seal.sealed_lsn,
            "invariant: successor without tail copy must match sealed LSN"
        );
        assert_eq!(
            successor_applied_lsn, epoch_seal.sealed_lsn,
            "invariant: successor without tail copy must have applied sealed LSN"
        );
    }

    Ok(ManualRecoveryPlan {
        epoch_seal,
        tail_copy_needed,
        evidence,
    })
}

fn validate_recovery_specs(
    old_epoch: u64,
    spec: &StrictQuorumSpec,
    joint_new_spec: Option<&StrictQuorumSpec>,
) -> Result<u64, ManualRecoveryRejection> {
    spec.validate()
        .map_err(|error| ManualRecoveryRejection::InvalidQuorumSpec {
            spec_label: "old_spec",
            error,
        })?;
    if let Some(new_spec) = joint_new_spec {
        new_spec
            .validate()
            .map_err(|error| ManualRecoveryRejection::InvalidQuorumSpec {
                spec_label: "joint_new_spec",
                error,
            })?;
    }
    old_epoch
        .checked_add(1)
        .ok_or(ManualRecoveryRejection::EpochOverflow { old_epoch })
}

fn validate_desired_successor_in_spec(
    desired_id: &str,
    target_spec: &StrictQuorumSpec,
) -> Result<(), ManualRecoveryRejection> {
    if desired_id == target_spec.owner_id {
        return Err(ManualRecoveryRejection::IneligibleSuccessor {
            node_id: desired_id.to_owned(),
            reason: "failed owner cannot be selected as remote recovery successor".to_owned(),
        });
    }
    if target_spec
        .eligible_remote_replicas()
        .iter()
        .any(|replica| replica.node_id == desired_id)
    {
        return Ok(());
    }
    if let Some(replica) = target_spec
        .remote_replicas
        .iter()
        .find(|replica| replica.node_id == desired_id)
    {
        return Err(ManualRecoveryRejection::IneligibleSuccessor {
            node_id: desired_id.to_owned(),
            reason: format!(
                "durability class {} is not eligible for strict recovery",
                replica.durability_class
            ),
        });
    }
    Err(ManualRecoveryRejection::IneligibleSuccessor {
        node_id: desired_id.to_owned(),
        reason: "node is not an eligible FullDurable remote replica in target spec".to_owned(),
    })
}

fn collect_eligible_remote_targets(
    spec: &StrictQuorumSpec,
    joint_new_spec: Option<&StrictQuorumSpec>,
) -> Result<BTreeMap<String, String>, ManualRecoveryRejection> {
    let mut targets: BTreeMap<String, String> = BTreeMap::new();
    for replica in spec.eligible_remote_replicas() {
        targets.insert(replica.node_id.clone(), replica.region.clone());
    }
    if let Some(new_spec) = joint_new_spec {
        for replica in new_spec.eligible_remote_replicas() {
            match targets.get(&replica.node_id) {
                Some(existing_region) if existing_region.as_str() != replica.region.as_str() => {
                    return Err(ManualRecoveryRejection::ProbeRegionMismatch {
                        node_id: replica.node_id.clone(),
                        expected_region: existing_region.clone(),
                        observed_region: replica.region.clone(),
                    });
                }
                Some(_) => {}
                None => {
                    targets.insert(replica.node_id.clone(), replica.region.clone());
                }
            }
        }
    }
    Ok(targets)
}

fn probe_eligible_remotes(
    range_id: u64,
    old_epoch: u64,
    targets: &BTreeMap<String, String>,
    client: &dyn RecoveryProbeClient,
) -> Result<(Vec<ReplicaCursorProbe>, Vec<UnreachableReplica>), ManualRecoveryRejection> {
    let mut probed = Vec::with_capacity(targets.len());
    let mut unreachable = Vec::new();

    for (expected_node_id, expected_region) in targets {
        match client.probe_replica(expected_node_id, range_id) {
            Err(reason) => unreachable.push(UnreachableReplica {
                node_id: expected_node_id.clone(),
                region: expected_region.clone(),
                reason,
            }),
            Ok(probe) => {
                if probe.node_id != *expected_node_id {
                    return Err(ManualRecoveryRejection::ProbeIdentityMismatch {
                        expected_node_id: expected_node_id.clone(),
                        observed_node_id: probe.node_id,
                    });
                }
                if probe.region != *expected_region {
                    return Err(ManualRecoveryRejection::ProbeRegionMismatch {
                        node_id: expected_node_id.clone(),
                        expected_region: expected_region.clone(),
                        observed_region: probe.region,
                    });
                }
                // Non-FullDurable probes (witness/archive/relay/in-memory/async-wal)
                // are strictly ignored and cannot satisfy recovery quorum.
                if !probe.durability_class.is_strict_data_eligible() {
                    unreachable.push(UnreachableReplica {
                        node_id: expected_node_id.clone(),
                        region: expected_region.clone(),
                        reason: format!(
                            "ignored ineligible durability class {}",
                            probe.durability_class
                        ),
                    });
                    continue;
                }
                if probe.epoch != old_epoch {
                    return Err(ManualRecoveryRejection::OldEpochMismatch {
                        expected: old_epoch,
                        observed: probe.epoch,
                        node_id: probe.node_id,
                    });
                }
                if !probe.gap_free {
                    return Err(ManualRecoveryRejection::GapDetected {
                        node_id: probe.node_id,
                        durable_lsn: probe.durable_lsn,
                    });
                }
                if probe.applied_lsn > probe.durable_lsn {
                    return Err(ManualRecoveryRejection::InconsistentReplicaCursor {
                        node_id: probe.node_id,
                        reason: format!(
                            "applied_lsn {} exceeds durable_lsn {}",
                            probe.applied_lsn, probe.durable_lsn
                        ),
                    });
                }
                probed.push(probe);
            }
        }
    }

    Ok((probed, unreachable))
}

fn check_spec_recovery_quorum(
    spec: &StrictQuorumSpec,
    reachable_ids: &BTreeSet<String>,
) -> Result<usize, ManualRecoveryRejection> {
    let eligible_remotes = spec.eligible_remote_replicas();
    let mut missing_nodes = Vec::new();
    let mut reached = 0usize;
    for replica in eligible_remotes {
        if reachable_ids.contains(&replica.node_id) {
            reached += 1;
        } else {
            missing_nodes.push(replica.node_id.clone());
        }
    }
    if reached < spec.remote_recovery_quorum_min {
        missing_nodes.sort();
        return Err(ManualRecoveryRejection::RecoveryQuorumNotMet {
            required: spec.remote_recovery_quorum_min,
            reachable_eligible: reached,
            missing_nodes,
        });
    }
    Ok(reached)
}

fn verify_no_conflicting_tail_hashes(
    probed: &[ReplicaCursorProbe],
) -> Result<(), ManualRecoveryRejection> {
    let mut seen: BTreeMap<(u64, u64), (&str, [u8; 32])> = BTreeMap::new();
    for probe in probed {
        let key = (probe.term, probe.durable_lsn);
        if let Some(&(first_node, first_hash)) = seen.get(&key) {
            if probe.tail_hash_blake3 != first_hash {
                return Err(ManualRecoveryRejection::ConflictingTailHash {
                    lsn: probe.durable_lsn,
                    node_a: first_node.to_owned(),
                    hash_a: first_hash,
                    node_b: probe.node_id.clone(),
                    hash_b: probe.tail_hash_blake3,
                });
            }
        } else {
            seen.insert(key, (probe.node_id.as_str(), probe.tail_hash_blake3));
        }
    }
    Ok(())
}

fn select_successor<'a>(
    target_spec: &StrictQuorumSpec,
    desired_successor_id: Option<&str>,
    probed: &'a [ReplicaCursorProbe],
) -> Result<&'a ReplicaCursorProbe, ManualRecoveryRejection> {
    let target_eligible: BTreeSet<&str> = target_spec
        .eligible_remote_replicas()
        .into_iter()
        .map(|replica| replica.node_id.as_str())
        .collect();

    if let Some(desired_id) = desired_successor_id {
        return probed
            .iter()
            .find(|probe| probe.node_id == desired_id)
            .ok_or_else(|| ManualRecoveryRejection::IneligibleSuccessor {
                node_id: desired_id.to_owned(),
                reason: "desired successor is unreachable or not FullDurable".to_owned(),
            });
    }

    probed
        .iter()
        .filter(|probe| target_eligible.contains(probe.node_id.as_str()))
        .max_by(|left, right| {
            left.term
                .cmp(&right.term)
                .then_with(|| left.durable_lsn.cmp(&right.durable_lsn))
                .then_with(|| left.applied_lsn.cmp(&right.applied_lsn))
                .then_with(|| right.node_id.cmp(&left.node_id))
        })
        .ok_or_else(|| ManualRecoveryRejection::IneligibleSuccessor {
            node_id: String::new(),
            reason: "no reachable FullDurable remote replica in target spec".to_owned(),
        })
}

fn select_highest_donor<'a>(
    probed: &'a [ReplicaCursorProbe],
    successor_id: &str,
) -> &'a ReplicaCursorProbe {
    probed
        .iter()
        .max_by(|left, right| {
            left.term
                .cmp(&right.term)
                .then_with(|| left.durable_lsn.cmp(&right.durable_lsn))
                .then_with(|| (left.node_id == successor_id).cmp(&(right.node_id == successor_id)))
                .then_with(|| left.applied_lsn.cmp(&right.applied_lsn))
                .then_with(|| right.node_id.cmp(&left.node_id))
        })
        .expect("invariant: recovery quorum guarantees at least one probed replica")
}

fn verify_highest_covers_known_committed(
    probed: &[ReplicaCursorProbe],
    highest: &ReplicaCursorProbe,
) -> Result<(), ManualRecoveryRejection> {
    for probe in probed {
        if probe.known_committed_lsn > highest.durable_lsn {
            return Err(ManualRecoveryRejection::InconsistentReplicaCursor {
                node_id: probe.node_id.clone(),
                reason: format!(
                    "known_committed_lsn {} exceeds highest discovered durable_lsn {}",
                    probe.known_committed_lsn, highest.durable_lsn
                ),
            });
        }
    }
    Ok(())
}

fn build_tail_copy_directive(
    highest: &ReplicaCursorProbe,
    successor: &ReplicaCursorProbe,
) -> Option<TailCopyDirective> {
    if successor.term < highest.term {
        return Some(TailCopyDirective {
            from_node_id: highest.node_id.clone(),
            to_node_id: successor.node_id.clone(),
            after_lsn: successor.known_committed_lsn.min(successor.applied_lsn),
            through_lsn: highest.durable_lsn,
        });
    }
    if successor.durable_lsn < highest.durable_lsn {
        return Some(TailCopyDirective {
            from_node_id: highest.node_id.clone(),
            to_node_id: successor.node_id.clone(),
            after_lsn: successor.durable_lsn,
            through_lsn: highest.durable_lsn,
        });
    }
    if successor.applied_lsn < highest.durable_lsn {
        return Some(TailCopyDirective {
            from_node_id: highest.node_id.clone(),
            to_node_id: successor.node_id.clone(),
            after_lsn: successor.applied_lsn,
            through_lsn: highest.durable_lsn,
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::super::op_dedup::{
        compute_request_fingerprint, decode_record, encode_record, OpDedupLookup, OpDedupRecord,
        OpOutcomeSummary, OperationId, RangeOpDedupTable,
    };
    use super::super::strict_durability::{
        ReplicaDescriptor, WriteAckProgress, WriteDurabilityDecision,
    };
    use super::*;

    struct MockProbeClient {
        responses: BTreeMap<String, Result<ReplicaCursorProbe, String>>,
    }

    impl MockProbeClient {
        fn new() -> Self {
            Self {
                responses: BTreeMap::new(),
            }
        }

        fn insert_ok(&mut self, probe: ReplicaCursorProbe) {
            self.responses.insert(probe.node_id.clone(), Ok(probe));
        }

        fn insert_err(&mut self, node_id: &str, err: &str) {
            self.responses
                .insert(node_id.to_owned(), Err(err.to_owned()));
        }
    }

    impl RecoveryProbeClient for MockProbeClient {
        fn probe_replica(
            &self,
            node_id: &str,
            _range_id: u64,
        ) -> Result<ReplicaCursorProbe, String> {
            self.responses
                .get(node_id)
                .cloned()
                .unwrap_or_else(|| Err(format!("node {node_id} unreachable")))
        }
    }

    fn hash_for_lsn(lsn: u64) -> [u8; 32] {
        *blake3::hash(&lsn.to_le_bytes()).as_bytes()
    }

    fn three_region_spec() -> StrictQuorumSpec {
        StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![
                ReplicaDescriptor::new("a2", "region-a", ReplicaDurabilityClass::FullDurable),
                ReplicaDescriptor::new("a3", "region-a", ReplicaDurabilityClass::FullDurable),
            ],
            remote_replicas: vec![
                ReplicaDescriptor::new("b1", "region-b", ReplicaDurabilityClass::FullDurable),
                ReplicaDescriptor::new("c1", "region-c", ReplicaDurabilityClass::FullDurable),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        }
    }

    fn probe(
        node_id: &str,
        region: &str,
        class: ReplicaDurabilityClass,
        epoch: u64,
        term: u64,
        durable_lsn: u64,
        applied_lsn: u64,
    ) -> ReplicaCursorProbe {
        ReplicaCursorProbe {
            node_id: node_id.to_owned(),
            region: region.to_owned(),
            durability_class: class,
            epoch,
            term,
            durable_lsn,
            applied_lsn,
            known_committed_lsn: durable_lsn,
            tail_hash_blake3: hash_for_lsn(durable_lsn),
            gap_free: true,
        }
    }

    #[test]
    fn adr0089_exact_a_dead_b_42_c_41_emits_tail_copy_and_epoch_seal() {
        let spec = three_region_spec();
        let mut client = MockProbeClient::new();
        client.insert_ok(probe(
            "b1",
            "region-b",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            42,
            42,
        ));
        client.insert_ok(probe(
            "c1",
            "region-c",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            41,
            41,
        ));

        let plan = plan_manual_strict_recovery(10, 3, &spec, None, Some("c1"), &client)
            .expect("invariant: intersecting quorum produces recovery plan");

        assert_eq!(plan.epoch_seal.range_id, 10);
        assert_eq!(plan.epoch_seal.old_epoch, 3);
        assert_eq!(plan.epoch_seal.new_epoch, 4);
        assert_eq!(plan.epoch_seal.sealed_lsn, 42);
        assert_eq!(plan.epoch_seal.sealed_term, 7);
        assert_eq!(plan.epoch_seal.sealed_tail_hash_blake3, hash_for_lsn(42));
        assert_eq!(plan.epoch_seal.source_node_id, "b1");
        assert_eq!(plan.epoch_seal.successor_node_id, "c1");
        assert_eq!(
            plan.epoch_seal.participating_nodes,
            vec!["b1".to_owned(), "c1".to_owned()]
        );
        assert_eq!(
            plan.tail_copy_needed,
            Some(TailCopyDirective {
                from_node_id: "b1".to_owned(),
                to_node_id: "c1".to_owned(),
                after_lsn: 41,
                through_lsn: 42,
            })
        );
        assert!(plan.evidence.recovery_quorum_satisfied);
        assert_eq!(plan.evidence.highest_discovered_lsn, 42);

        // Promoting b1 directly requires no tail copy when applied_lsn == durable_lsn == 42.
        let plan_b = plan_manual_strict_recovery(10, 3, &spec, None, Some("b1"), &client)
            .expect("invariant: promoting b1 succeeds");
        assert_eq!(plan_b.tail_copy_needed, None);
        assert_eq!(plan_b.epoch_seal.successor_node_id, "b1");

        // If b1 is durable at 42 but only applied through 40, emit local catch-up directive.
        client.insert_ok(probe(
            "b1",
            "region-b",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            42,
            40,
        ));
        let plan_b_lag = plan_manual_strict_recovery(10, 3, &spec, None, Some("b1"), &client)
            .expect("invariant: lagging apply emits catch-up directive");
        assert_eq!(
            plan_b_lag.tail_copy_needed,
            Some(TailCopyDirective {
                from_node_id: "b1".to_owned(),
                to_node_id: "b1".to_owned(),
                after_lsn: 40,
                through_lsn: 42,
            })
        );
    }

    #[test]
    fn hidden_covering_mirror_control_refuses_to_serve_stale_41() {
        let spec = three_region_spec();
        let mut client = MockProbeClient::new();
        client.insert_err("b1", "partitioned / unreachable");
        client.insert_ok(probe(
            "c1",
            "region-c",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            41,
            41,
        ));

        let rejection = plan_manual_strict_recovery(10, 3, &spec, None, Some("c1"), &client)
            .expect_err("invariant: missing covering mirror b1 must fail closed");
        assert_eq!(
            rejection,
            ManualRecoveryRejection::RecoveryQuorumNotMet {
                required: 2,
                reachable_eligible: 1,
                missing_nodes: vec!["b1".to_owned()],
            }
        );
    }

    #[test]
    fn witness_archive_and_in_memory_probes_are_ignored_and_cannot_satisfy_quorum() {
        let spec = three_region_spec();
        for ineligible in [
            ReplicaDurabilityClass::Witness,
            ReplicaDurabilityClass::Archive,
            ReplicaDurabilityClass::InMemory,
            ReplicaDurabilityClass::Relay,
            ReplicaDurabilityClass::AsyncWal,
        ] {
            let mut client = MockProbeClient::new();
            client.insert_ok(probe("b1", "region-b", ineligible, 3, 7, 42, 42));
            client.insert_ok(probe(
                "c1",
                "region-c",
                ReplicaDurabilityClass::FullDurable,
                3,
                7,
                41,
                41,
            ));

            let rejection = plan_manual_strict_recovery(10, 3, &spec, None, Some("c1"), &client)
                .expect_err("invariant: ineligible probe must not count toward recovery quorum");
            assert_eq!(
                rejection,
                ManualRecoveryRejection::RecoveryQuorumNotMet {
                    required: 2,
                    reachable_eligible: 1,
                    missing_nodes: vec!["b1".to_owned()],
                }
            );
        }

        // Spec containing an explicit witness also rejects promoting that witness.
        let mut spec_with_witness = three_region_spec();
        spec_with_witness
            .remote_replicas
            .push(ReplicaDescriptor::new(
                "w1",
                "region-w",
                ReplicaDurabilityClass::Witness,
            ));
        let client = MockProbeClient::new();
        let err = plan_manual_strict_recovery(10, 3, &spec_with_witness, None, Some("w1"), &client)
            .expect_err("invariant: witness cannot be recovery successor");
        assert!(matches!(
            err,
            ManualRecoveryRejection::IneligibleSuccessor { node_id, .. } if node_id == "w1"
        ));
    }

    #[test]
    fn conflicting_tail_hash_gap_and_epoch_mismatch_fail_closed() {
        let spec = three_region_spec();

        // Conflicting BLAKE3 tail hash at same (term=7, lsn=42).
        let mut conflict_client = MockProbeClient::new();
        let mut b_probe = probe(
            "b1",
            "region-b",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            42,
            42,
        );
        let mut c_probe = probe(
            "c1",
            "region-c",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            42,
            42,
        );
        b_probe.tail_hash_blake3 = *blake3::hash(b"branch-b").as_bytes();
        c_probe.tail_hash_blake3 = *blake3::hash(b"branch-c").as_bytes();
        conflict_client.insert_ok(b_probe.clone());
        conflict_client.insert_ok(c_probe.clone());

        assert_eq!(
            plan_manual_strict_recovery(10, 3, &spec, None, None, &conflict_client),
            Err(ManualRecoveryRejection::ConflictingTailHash {
                lsn: 42,
                node_a: "b1".to_owned(),
                hash_a: b_probe.tail_hash_blake3,
                node_b: "c1".to_owned(),
                hash_b: c_probe.tail_hash_blake3,
            })
        );

        // Non-gap-free WAL fails closed with GapDetected.
        let mut gap_client = MockProbeClient::new();
        let mut gapped = probe(
            "b1",
            "region-b",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            42,
            42,
        );
        gapped.gap_free = false;
        gap_client.insert_ok(gapped);
        gap_client.insert_ok(probe(
            "c1",
            "region-c",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            41,
            41,
        ));
        assert_eq!(
            plan_manual_strict_recovery(10, 3, &spec, None, None, &gap_client),
            Err(ManualRecoveryRejection::GapDetected {
                node_id: "b1".to_owned(),
                durable_lsn: 42,
            })
        );

        // Stale/mismatched epoch fails closed with OldEpochMismatch.
        let mut epoch_client = MockProbeClient::new();
        epoch_client.insert_ok(probe(
            "b1",
            "region-b",
            ReplicaDurabilityClass::FullDurable,
            4,
            7,
            42,
            42,
        ));
        epoch_client.insert_ok(probe(
            "c1",
            "region-c",
            ReplicaDurabilityClass::FullDurable,
            3,
            7,
            41,
            41,
        ));
        assert_eq!(
            plan_manual_strict_recovery(10, 3, &spec, None, None, &epoch_client),
            Err(ManualRecoveryRejection::OldEpochMismatch {
                expected: 3,
                observed: 4,
                node_id: "b1".to_owned(),
            })
        );
    }

    #[test]
    fn joint_membership_manual_recovery_requires_both_old_and_new_recovery_quorums() {
        let old_spec = three_region_spec(); // remote: {b1, c1}, r=2
        let new_spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![
                ReplicaDescriptor::new("a2", "region-a", ReplicaDurabilityClass::FullDurable),
                ReplicaDescriptor::new("a3", "region-a", ReplicaDurabilityClass::FullDurable),
            ],
            remote_replicas: vec![
                ReplicaDescriptor::new("c1", "region-c", ReplicaDurabilityClass::FullDurable),
                ReplicaDescriptor::new("d1", "region-d", ReplicaDurabilityClass::FullDurable),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };

        // Only {b1, c1} reachable -> satisfies old_spec, fails new_spec (missing d1).
        let mut partial = MockProbeClient::new();
        partial.insert_ok(probe(
            "b1",
            "region-b",
            ReplicaDurabilityClass::FullDurable,
            2,
            5,
            50,
            50,
        ));
        partial.insert_ok(probe(
            "c1",
            "region-c",
            ReplicaDurabilityClass::FullDurable,
            2,
            5,
            49,
            49,
        ));
        partial.insert_err("d1", "region-d unreachable");
        assert_eq!(
            plan_manual_strict_recovery(10, 2, &old_spec, Some(&new_spec), Some("c1"), &partial),
            Err(ManualRecoveryRejection::RecoveryQuorumNotMet {
                required: 2,
                reachable_eligible: 1,
                missing_nodes: vec!["d1".to_owned()],
            })
        );

        // Once d1 is also reachable, BOTH old and new recovery quorums are satisfied and
        // b1's LSN 50 is discovered and copied to c1.
        partial.insert_ok(probe(
            "d1",
            "region-d",
            ReplicaDurabilityClass::FullDurable,
            2,
            5,
            49,
            49,
        ));
        let plan =
            plan_manual_strict_recovery(10, 2, &old_spec, Some(&new_spec), Some("c1"), &partial)
                .expect("invariant: joint recovery succeeds when both quorums are met");
        assert_eq!(plan.epoch_seal.sealed_lsn, 50);
        assert_eq!(plan.epoch_seal.source_node_id, "b1");
        assert_eq!(plan.epoch_seal.successor_node_id, "c1");
        assert_eq!(plan.evidence.joint_new_quorum_required, Some(2));
        assert_eq!(plan.evidence.joint_new_quorum_reached, Some(2));
        assert_eq!(
            plan.tail_copy_needed,
            Some(TailCopyDirective {
                from_node_id: "b1".to_owned(),
                to_node_id: "c1".to_owned(),
                after_lsn: 49,
                through_lsn: 50,
            })
        );
    }

    #[derive(Clone)]
    struct SimWalRecord {
        lsn: u64,
        term: u64,
        payload: Vec<u8>,
        encoded_op_dedup: Vec<u8>,
        chained_tail_hash: [u8; 32],
    }

    struct SimNode {
        node_id: String,
        region: String,
        durability_class: ReplicaDurabilityClass,
        epoch: u64,
        term: u64,
        wal: Vec<SimWalRecord>,
        durable_lsn: u64,
        applied_lsn: u64,
        known_committed_lsn: u64,
        dedup: RangeOpDedupTable,
        alive: bool,
        reachable_for_recovery: bool,
    }

    impl SimNode {
        fn new(node_id: &str, region: &str, durability_class: ReplicaDurabilityClass) -> Self {
            Self {
                node_id: node_id.to_owned(),
                region: region.to_owned(),
                durability_class,
                epoch: 1,
                term: 1,
                wal: Vec::new(),
                durable_lsn: 0,
                applied_lsn: 0,
                known_committed_lsn: 0,
                dedup: RangeOpDedupTable::new(),
                alive: true,
                reachable_for_recovery: true,
            }
        }

        fn tail_hash(&self) -> [u8; 32] {
            self.wal
                .last()
                .map_or([0u8; 32], |entry| entry.chained_tail_hash)
        }

        fn append_durable_and_apply(&mut self, entry: SimWalRecord) {
            assert_eq!(
                entry.lsn,
                self.durable_lsn + 1,
                "invariant: simulated WAL remains gap-free"
            );
            let op_rec =
                decode_record(&entry.encoded_op_dedup).expect("invariant: valid encoded dedup");
            self.dedup
                .record_applied(op_rec)
                .expect("invariant: op-dedup applied atomically with WAL");
            self.durable_lsn = entry.lsn;
            self.applied_lsn = entry.lsn;
            self.term = entry.term;
            self.wal.push(entry);
        }

        fn cursor_probe(&self) -> ReplicaCursorProbe {
            ReplicaCursorProbe {
                node_id: self.node_id.clone(),
                region: self.region.clone(),
                durability_class: self.durability_class,
                epoch: self.epoch,
                term: self.term,
                durable_lsn: self.durable_lsn,
                applied_lsn: self.applied_lsn,
                known_committed_lsn: self.known_committed_lsn,
                tail_hash_blake3: self.tail_hash(),
                gap_free: true,
            }
        }
    }

    struct SimCluster {
        nodes: BTreeMap<String, SimNode>,
    }

    impl SimCluster {
        fn new_three_region_with_witness() -> Self {
            let mut nodes = BTreeMap::new();
            for (id, region, class) in [
                ("a1", "region-a", ReplicaDurabilityClass::FullDurable),
                ("a2", "region-a", ReplicaDurabilityClass::FullDurable),
                ("a3", "region-a", ReplicaDurabilityClass::FullDurable),
                ("b1", "region-b", ReplicaDurabilityClass::FullDurable),
                ("c1", "region-c", ReplicaDurabilityClass::FullDurable),
                ("w1", "region-w", ReplicaDurabilityClass::Witness),
            ] {
                nodes.insert(id.to_owned(), SimNode::new(id, region, class));
            }
            Self { nodes }
        }

        fn node(&self, id: &str) -> &SimNode {
            self.nodes.get(id).expect("invariant: sim node exists")
        }

        fn node_mut(&mut self, id: &str) -> &mut SimNode {
            self.nodes.get_mut(id).expect("invariant: sim node exists")
        }

        fn replicate_and_evaluate(
            &mut self,
            spec: &StrictQuorumSpec,
            op_id: &str,
            created_at_ms: u64,
            payload: &[u8],
            targets: &[&str],
            failed_remotes: &[(&str, &str)],
        ) -> WriteDurabilityDecision {
            let entry = self.make_wal_entry("a1", op_id, created_at_ms, payload);
            let lsn = entry.lsn;
            let mut ack = WriteAckProgress::new(spec.clone(), lsn)
                .expect("invariant: valid progress tracker");
            for &target in targets {
                self.node_mut(target)
                    .append_durable_and_apply(entry.clone());
                if target == spec.owner_id {
                    ack.record_owner_local_durable(lsn);
                } else {
                    let class = self.node(target).durability_class;
                    ack.record_ack(target, class, lsn);
                }
            }
            for &(node_id, reason) in failed_remotes {
                ack.record_replica_failure(node_id, reason);
            }
            ack.evaluate()
        }

        fn apply_tail_copy_and_seal(&mut self, plan: &ManualRecoveryPlan) {
            if let Some(tail_copy) = &plan.tail_copy_needed {
                let copied_entries: Vec<SimWalRecord> = self
                    .node(&tail_copy.from_node_id)
                    .wal
                    .iter()
                    .filter(|rec| rec.lsn > tail_copy.after_lsn && rec.lsn <= tail_copy.through_lsn)
                    .cloned()
                    .collect();
                for rec in copied_entries {
                    self.node_mut(&tail_copy.to_node_id)
                        .append_durable_and_apply(rec);
                }
            }
            let successor = self.node_mut(&plan.epoch_seal.successor_node_id);
            successor.epoch = plan.epoch_seal.new_epoch;
            successor.known_committed_lsn = plan.epoch_seal.sealed_lsn;
        }

        fn make_wal_entry(
            &self,
            owner_id: &str,
            op_id: &str,
            created_at_ms: u64,
            payload: &[u8],
        ) -> SimWalRecord {
            let owner = self.node(owner_id);
            let next_lsn = owner.durable_lsn + 1;
            let fp = compute_request_fingerprint("ledger", 1, payload);
            let result_digest = *blake3::hash(payload).as_bytes();
            let op_rec = OpDedupRecord {
                operation_id: OperationId::new(op_id, created_at_ms)
                    .expect("invariant: valid test op"),
                request_fingerprint_blake3: fp,
                outcome: OpOutcomeSummary {
                    applied_lsn: next_lsn,
                    ownership_epoch: owner.epoch,
                    affected_rows: 1,
                    result_digest_blake3: result_digest,
                },
            };
            let encoded_op_dedup = encode_record(&op_rec).expect("invariant: encode op record");
            let mut hasher = blake3::Hasher::new();
            hasher.update(&owner.tail_hash());
            hasher.update(&owner.term.to_le_bytes());
            hasher.update(&next_lsn.to_le_bytes());
            hasher.update(payload);
            hasher.update(&encoded_op_dedup);
            SimWalRecord {
                lsn: next_lsn,
                term: owner.term,
                payload: payload.to_vec(),
                encoded_op_dedup,
                chained_tail_hash: *hasher.finalize().as_bytes(),
            }
        }
    }

    impl RecoveryProbeClient for SimCluster {
        fn probe_replica(
            &self,
            node_id: &str,
            _range_id: u64,
        ) -> Result<ReplicaCursorProbe, String> {
            let node = self
                .nodes
                .get(node_id)
                .ok_or_else(|| format!("unknown node {node_id}"))?;
            if !node.alive || !node.reachable_for_recovery {
                return Err(format!("node {node_id} unreachable"));
            }
            Ok(node.cursor_probe())
        }
    }

    #[test]
    fn manual_recovery_discovers_committed_prefix_after_owner_region_kill_and_wan_cut() {
        let mut spec = three_region_spec();
        spec.remote_replicas.push(ReplicaDescriptor::new(
            "w1",
            "region-w",
            ReplicaDurabilityClass::Witness,
        ));
        assert_eq!(spec.validate(), Ok(()));

        let mut sim = SimCluster::new_three_region_with_witness();

        // 1. Strict write #1 (op-1, LSN 1): durable on all FullDurable regions -> ConfirmedStrict.
        let d1 = sim.replicate_and_evaluate(
            &spec,
            "op-1",
            10_000,
            b"credit:+100",
            &["a1", "a2", "a3", "b1", "c1"],
            &[],
        );
        assert_eq!(d1, WriteDurabilityDecision::ConfirmedStrict);
        for target in ["a1", "a2", "a3", "b1", "c1"] {
            sim.node_mut(target).known_committed_lsn = 1;
        }

        // 2. Strict write #2 (op-2, LSN 2): delayed flush on c1 (stays at LSN 1), while region-a
        //    and b1 fsync LSN 2 -> ConfirmedStrict! Client reply lost -> client marks Uncertain.
        let d2 = sim.replicate_and_evaluate(
            &spec,
            "op-2",
            10_100,
            b"debit:-40",
            &["a1", "a2", "a3", "b1"],
            &[],
        );
        assert_eq!(d2, WriteDurabilityDecision::ConfirmedStrict);

        // 3. WAN cut before op-3 (LSN 3): 3/3 local copies persist LSN 3, remotes fail -> MUST
        //    fail closed (Impossible), never confirming on local majority alone.
        let d3 = sim.replicate_and_evaluate(
            &spec,
            "op-3",
            10_200,
            b"debit:-25",
            &["a1", "a2", "a3"],
            &[("b1", "WAN cut"), ("c1", "WAN cut")],
        );
        assert!(matches!(d3, WriteDurabilityDecision::Impossible { .. }));

        // 4. Immediate owner-region kill destroys region-a before c1 ever receives LSN 2.
        for dead in ["a1", "a2", "a3"] {
            sim.node_mut(dead).alive = false;
        }

        // 5. Hidden covering mirror control: while b1 is hidden, recovery refuses stale c1.
        sim.node_mut("b1").reachable_for_recovery = false;
        assert_eq!(
            plan_manual_strict_recovery(1, 1, &spec, None, Some("c1"), &sim),
            Err(ManualRecoveryRejection::RecoveryQuorumNotMet {
                required: 2,
                reachable_eligible: 1,
                missing_nodes: vec!["b1".to_owned()],
            })
        );

        // 6. Both surviving FullDurable remotes reachable -> discover LSN 2 and emit tail copy.
        sim.node_mut("b1").reachable_for_recovery = true;
        let plan = plan_manual_strict_recovery(1, 1, &spec, None, Some("c1"), &sim)
            .expect("invariant: manual recovery succeeds across intersecting quorum");
        assert_eq!(plan.epoch_seal.old_epoch, 1);
        assert_eq!(plan.epoch_seal.new_epoch, 2);
        assert_eq!(plan.epoch_seal.sealed_lsn, 2);
        assert_eq!(plan.epoch_seal.source_node_id, "b1");
        assert_eq!(plan.epoch_seal.successor_node_id, "c1");
        assert_eq!(
            plan.tail_copy_needed,
            Some(TailCopyDirective {
                from_node_id: "b1".to_owned(),
                to_node_id: "c1".to_owned(),
                after_lsn: 1,
                through_lsn: 2,
            })
        );

        // 7. Execute tail copy from b1 to c1 and seal epoch 2.
        sim.apply_tail_copy_and_seal(&plan);
        let successor = sim.node("c1");
        assert_eq!(
            successor.tail_hash(),
            plan.epoch_seal.sealed_tail_hash_blake3
        );

        // 8. Verify zero acknowledged write loss and exact op-ID retry resolution on c1.
        let op1_id = OperationId::new("op-1", 10_000).expect("invariant: valid op-1");
        let op1_fp = compute_request_fingerprint("ledger", 1, b"credit:+100");
        assert!(matches!(
            successor
                .dedup
                .lookup(&op1_id, op1_fp, successor.known_committed_lsn)
                .expect("invariant: lookup op-1"),
            OpDedupLookup::HitCompleted(outcome) if outcome.applied_lsn == 1
        ));

        let op2_id = OperationId::new("op-2", 10_100).expect("invariant: valid op-2");
        let op2_fp = compute_request_fingerprint("ledger", 1, b"debit:-40");
        assert!(matches!(
            successor
                .dedup
                .lookup(&op2_id, op2_fp, successor.known_committed_lsn)
                .expect("invariant: lookup op-2"),
            OpDedupLookup::HitCompleted(outcome) if outcome.applied_lsn == 2
        ));

        let op2_tampered_fp = compute_request_fingerprint("ledger", 1, b"debit:-999");
        assert!(matches!(
            successor
                .dedup
                .lookup(&op2_id, op2_tampered_fp, successor.known_committed_lsn)
                .expect("invariant: lookup tampered op-2"),
            OpDedupLookup::PayloadMismatch { .. }
        ));

        let op3_id = OperationId::new("op-3", 10_200).expect("invariant: valid op-3");
        let op3_fp = compute_request_fingerprint("ledger", 1, b"debit:-25");
        assert_eq!(
            successor
                .dedup
                .lookup(&op3_id, op3_fp, successor.known_committed_lsn)
                .expect("invariant: lookup op-3"),
            OpDedupLookup::Miss
        );
        assert_eq!(successor.wal.len(), 2);
        assert_eq!(successor.wal[0].payload, b"credit:+100");
        assert_eq!(successor.wal[1].payload, b"debit:-40");
    }
}
