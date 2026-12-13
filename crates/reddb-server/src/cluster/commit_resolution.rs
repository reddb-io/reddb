//! Commit policy resolution for multi-writer clusters (issue #1001, PRD #987).
//!
//! A cluster has one global default [`CommitPolicy`], and a collection may
//! declare a stricter or looser override when its model semantics justify it
//! (see the [clustering glossary](../../../.red/context/clustering.md) entries
//! *Commit policy* and *Ephemeral-local commit*). This module is the single
//! deterministic place that combines those two inputs into the **effective**
//! policy a write actually commits under, and enforces the one safety rule that
//! the raw [`CommitPolicy`] type cannot express on its own:
//!
//! > Durable transactional, queue, audit, config, and vault collections must not
//! > *silently* use local-only acknowledgement once HA intent is declared.
//! > Only collections explicitly declared ephemeral/cache-like may opt into
//! > `local` commit, and they do so with documented failover semantics.
//!
//! ## Why a resolver rather than a field on the collection
//!
//! The effective policy is a function of three independent inputs — the cluster
//! default, the per-collection override, and whether the deployment has declared
//! HA intent — and the guardrail couples all three. Resolving them ad hoc at each
//! call site (write admission *and* failover eligibility both need the answer)
//! would let the two paths drift, so a misconfigured durable collection could be
//! admitted with `local` on the write path while failover still believed it was
//! quorum-durable. A single pure resolver keeps both paths reading the same
//! decision and makes the guardrail testable in isolation.
//!
//! ## Resolution
//!
//! 1. The effective policy is the collection override if present, otherwise the
//!    cluster default ([`ResolutionSource`] records which won).
//! 2. If the effective policy is local-only acknowledgement (`Local`, or the
//!    degenerate `AckN(0)` which [the policy docs](super::super::replication::commit_policy)
//!    define as equivalent to `Local`) **and** HA intent is declared:
//!    - a **durable** model ([`CollectionDataModel::is_durable`]) is rejected with
//!      [`CommitPolicyViolation::DurableLocalUnderHa`] — fail closed, the caller
//!      must not admit writes under a silently-degraded policy.
//!    - an **ephemeral/cache-like** model is allowed, tagged
//!      [`GuardrailDisposition::EphemeralLocalAllowed`] so the decision is
//!      explicit in the audit trail.
//! 3. Otherwise the resolution succeeds; the guardrail is
//!    [`GuardrailDisposition::Satisfied`] for a durable model under declared HA
//!    intent (the effective policy is genuinely durable), or
//!    [`GuardrailDisposition::NotApplicable`] when HA intent is not declared.
//!
//! The resolved policy also reports its **failover eligibility**
//! ([`CommitPolicyResolution::failover_eligibility`]): a durable policy means a
//! candidate may be promoted only if its log covers the range commit watermark,
//! while a local-ack policy carries an explicit data-loss window — the documented
//! failover semantics ephemeral/cache collections accept in exchange for `local`.

use crate::replication::CommitPolicy;

/// The durability model a collection declares for itself. The first five are
/// **durable** models whose data must survive a single-node loss; the last two
/// are explicitly **local-eligible** — losing their most recent unreplicated
/// writes on failover is an accepted trade for lower write latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectionDataModel {
    /// Durable transactional records — the default model for user data.
    Transactional,
    /// Durable work-queue collection (at-least-once delivery semantics).
    Queue,
    /// Append-only audit log.
    Audit,
    /// Cluster/application configuration.
    Config,
    /// Secret/credential material.
    Vault,
    /// Explicitly ephemeral data with no durability expectation.
    Ephemeral,
    /// Cache-like data that can be rebuilt from a source of truth.
    Cache,
}

impl CollectionDataModel {
    /// `true` for models whose data must survive a single-node loss and so may
    /// never silently acknowledge a write locally under declared HA intent.
    pub fn is_durable(self) -> bool {
        match self {
            Self::Transactional | Self::Queue | Self::Audit | Self::Config | Self::Vault => true,
            Self::Ephemeral | Self::Cache => false,
        }
    }

    /// `true` for the explicitly local-eligible models (`Ephemeral`, `Cache`)
    /// that may opt into local commit even under declared HA intent.
    pub fn allows_ephemeral_local(self) -> bool {
        !self.is_durable()
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Transactional => "transactional",
            Self::Queue => "queue",
            Self::Audit => "audit",
            Self::Config => "config",
            Self::Vault => "vault",
            Self::Ephemeral => "ephemeral",
            Self::Cache => "cache",
        }
    }
}

/// Whether the deployment has declared HA intent. The guardrail only restricts
/// local-only acknowledgement once intent is [`Declared`](Self::Declared); a
/// single-writer / non-HA deployment resolves policies without restriction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HaIntent {
    /// Multi-writer HA mode: durable models may not silently use `local`.
    Declared,
    /// No HA intent declared — the guardrail does not apply.
    #[default]
    None,
}

impl HaIntent {
    pub fn is_declared(self) -> bool {
        matches!(self, Self::Declared)
    }

    /// Parse from `RED_CLUSTER_HA_INTENT`. Truthy (`true`/`1`/`yes`/`declared`)
    /// means [`Declared`](Self::Declared); anything else (including unset) means
    /// [`None`](Self::None) so the guardrail stays off unless opted into.
    pub fn from_env() -> Self {
        match std::env::var("RED_CLUSTER_HA_INTENT") {
            Ok(raw) => Self::parse(raw.trim()),
            Err(_) => Self::None,
        }
    }

    pub fn parse(raw: &str) -> Self {
        let t = raw.trim();
        if t.eq_ignore_ascii_case("true")
            || t == "1"
            || t.eq_ignore_ascii_case("yes")
            || t.eq_ignore_ascii_case("declared")
        {
            Self::Declared
        } else {
            Self::None
        }
    }
}

/// Which input supplied the effective policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolutionSource {
    /// No collection override; the cluster global default applied.
    ClusterDefault,
    /// The collection's own override applied.
    CollectionOverride,
    /// A per-request override strengthened the already-resolved floor.
    RequestOverride,
}

impl ResolutionSource {
    pub fn label(self) -> &'static str {
        match self {
            Self::ClusterDefault => "cluster_default",
            Self::CollectionOverride => "collection_override",
            Self::RequestOverride => "request_override",
        }
    }
}

/// How the ephemeral-local guardrail dispositioned a successful resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardrailDisposition {
    /// HA intent not declared — the guardrail did not run.
    NotApplicable,
    /// Durable model under declared HA intent with a genuinely durable effective
    /// policy: the guardrail ran and was satisfied.
    Satisfied,
    /// Ephemeral/cache-like model explicitly permitted to use local commit under
    /// declared HA intent (documented failover semantics apply).
    EphemeralLocalAllowed,
}

/// Failover implication of a resolved commit policy. Consumed by failover
/// eligibility: a durable policy gates promotion on watermark coverage, while a
/// local-ack policy admits an explicit data-loss window on the promoted node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverEligibility {
    /// The effective policy is durable: a candidate may be promoted only if its
    /// applied log covers the range commit watermark.
    RequiresWatermarkCoverage,
    /// The effective policy is local-only: a promoted candidate may not have the
    /// failed owner's most recent local-only writes — an accepted, documented
    /// loss window for ephemeral/cache-like data.
    LocalAckDataLossWindow,
}

/// The deterministic outcome of resolving a cluster default + collection
/// override + HA intent against a collection's data model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitPolicyResolution {
    /// The policy the write actually commits under.
    pub effective: CommitPolicy,
    /// Which input supplied [`effective`](Self::effective).
    pub source: ResolutionSource,
    /// How the guardrail dispositioned this resolution.
    pub guardrail: GuardrailDisposition,
}

impl CommitPolicyResolution {
    /// `true` when the effective policy requires durability beyond the local WAL,
    /// i.e. failover must gate promotion on range-commit-watermark coverage.
    pub fn requires_durable_watermark(&self) -> bool {
        !is_local_ack(self.effective)
    }

    /// Failover implication of the resolved policy. See [`FailoverEligibility`].
    pub fn failover_eligibility(&self) -> FailoverEligibility {
        if self.requires_durable_watermark() {
            FailoverEligibility::RequiresWatermarkCoverage
        } else {
            FailoverEligibility::LocalAckDataLossWindow
        }
    }
}

/// Rejection raised when resolution would silently degrade a durable model to
/// local-only acknowledgement under declared HA intent. The caller must fail
/// closed rather than admit writes under the degraded policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitPolicyViolation {
    /// A durable model resolved to local-only acknowledgement under declared HA
    /// intent. `source` records whether the offending policy came from the
    /// cluster default or the collection's own override.
    DurableLocalUnderHa {
        model: CollectionDataModel,
        source: ResolutionSource,
    },
    /// A per-request override attempted to weaken the already-resolved floor.
    RequestBelowResolvedFloor {
        floor: CommitPolicy,
        requested: CommitPolicy,
    },
}

impl CommitPolicyViolation {
    pub fn message(&self) -> String {
        match self {
            Self::DurableLocalUnderHa { model, source } => format!(
                "durable collection model '{}' may not use local-only commit acknowledgement \
                 under declared HA intent (policy source: {})",
                model.label(),
                source.label()
            ),
            Self::RequestBelowResolvedFloor { floor, requested } => format!(
                "per-request commit policy '{}' is weaker than resolved floor '{}'",
                requested.detail_label(),
                floor.detail_label()
            ),
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::DurableLocalUnderHa { .. } => "DURABLE_LOCAL_UNDER_HA",
            Self::RequestBelowResolvedFloor { .. } => "COMMIT_POLICY_BELOW_FLOOR",
        }
    }
}

impl std::fmt::Display for CommitPolicyViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message())
    }
}

impl std::error::Error for CommitPolicyViolation {}

/// `true` when `policy` acknowledges a commit on local WAL durability alone:
/// `Local`, or the degenerate `AckN(0)` the policy docs define as equivalent.
pub fn is_local_ack(policy: CommitPolicy) -> bool {
    matches!(policy, CommitPolicy::Local | CommitPolicy::AckN(0))
}

fn durability_rank(policy: CommitPolicy) -> u64 {
    match policy {
        CommitPolicy::Local | CommitPolicy::AckN(0) => 0,
        CommitPolicy::RemoteWal => 10,
        CommitPolicy::AckN(n) => 100 + u64::from(n),
        CommitPolicy::Quorum => 10_000,
    }
}

/// Apply an optional per-request override to an already-resolved floor.
///
/// The request may strengthen durability for one write, but it may not weaken
/// the floor chosen by collection/HA resolution. Weakening is rejected rather
/// than clamped so callers can surface a typed client error.
pub fn resolve_request_commit_policy(
    floor: CommitPolicyResolution,
    request_override: Option<CommitPolicy>,
) -> Result<CommitPolicyResolution, CommitPolicyViolation> {
    let Some(requested) = request_override else {
        return Ok(floor);
    };

    if durability_rank(requested) < durability_rank(floor.effective) {
        return Err(CommitPolicyViolation::RequestBelowResolvedFloor {
            floor: floor.effective,
            requested,
        });
    }

    Ok(CommitPolicyResolution {
        effective: requested,
        source: ResolutionSource::RequestOverride,
        guardrail: floor.guardrail,
    })
}

/// Deterministically resolve the effective commit policy for one collection.
///
/// `cluster_default` is the global default; `collection_override` is the
/// collection's declared override (if any); `model` is the collection's
/// durability model; `ha_intent` is whether the deployment declared HA intent.
///
/// Returns the resolved policy, or [`CommitPolicyViolation`] when the guardrail
/// rejects a durable model degraded to local-only acknowledgement under HA
/// intent. The function is pure and side-effect free.
pub fn resolve_commit_policy(
    cluster_default: CommitPolicy,
    collection_override: Option<CommitPolicy>,
    model: CollectionDataModel,
    ha_intent: HaIntent,
) -> Result<CommitPolicyResolution, CommitPolicyViolation> {
    let (effective, source) = match collection_override {
        Some(p) => (p, ResolutionSource::CollectionOverride),
        None => (cluster_default, ResolutionSource::ClusterDefault),
    };

    let guardrail = if !ha_intent.is_declared() {
        // No HA intent: the guardrail does not constrain the resolution.
        GuardrailDisposition::NotApplicable
    } else if is_local_ack(effective) {
        if model.is_durable() {
            return Err(CommitPolicyViolation::DurableLocalUnderHa { model, source });
        }
        // Ephemeral/cache-like: explicitly permitted to opt into local commit.
        GuardrailDisposition::EphemeralLocalAllowed
    } else {
        // Durable model under declared HA intent with a genuinely durable policy.
        GuardrailDisposition::Satisfied
    };

    Ok(CommitPolicyResolution {
        effective,
        source,
        guardrail,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DURABLE: [CollectionDataModel; 5] = [
        CollectionDataModel::Transactional,
        CollectionDataModel::Queue,
        CollectionDataModel::Audit,
        CollectionDataModel::Config,
        CollectionDataModel::Vault,
    ];
    const LOCAL_ELIGIBLE: [CollectionDataModel; 2] =
        [CollectionDataModel::Ephemeral, CollectionDataModel::Cache];

    #[test]
    fn data_model_partition_local_ack_ha_parse_and_labels() {
        for m in DURABLE {
            assert!(
                m.is_durable() && !m.allows_ephemeral_local(),
                "{}",
                m.label()
            );
        }
        for m in LOCAL_ELIGIBLE {
            assert!(
                !m.is_durable() && m.allows_ephemeral_local(),
                "{}",
                m.label()
            );
        }
        assert!(is_local_ack(CommitPolicy::Local) && is_local_ack(CommitPolicy::AckN(0)));
        for p in [
            CommitPolicy::AckN(1),
            CommitPolicy::Quorum,
            CommitPolicy::RemoteWal,
        ] {
            assert!(!is_local_ack(p));
        }
        for s in ["true", "1", "YES", "declared"] {
            assert_eq!(HaIntent::parse(s), HaIntent::Declared);
        }
        for s in ["false", "", "nonsense"] {
            assert_eq!(HaIntent::parse(s), HaIntent::None);
        }
        assert_eq!(HaIntent::default(), HaIntent::None);
        assert_eq!(ResolutionSource::ClusterDefault.label(), "cluster_default");
        assert_eq!(
            ResolutionSource::CollectionOverride.label(),
            "collection_override"
        );
    }

    #[test]
    fn commit_policy_resolution_guardrails_overrides_and_failover_implications() {
        // Cluster default, collection override, determinism, and failover eligibility.
        let def = resolve_commit_policy(
            CommitPolicy::Quorum,
            None,
            CollectionDataModel::Transactional,
            HaIntent::Declared,
        )
        .unwrap();
        assert_eq!(
            (
                def.effective,
                def.source,
                def.guardrail,
                def.failover_eligibility()
            ),
            (
                CommitPolicy::Quorum,
                ResolutionSource::ClusterDefault,
                GuardrailDisposition::Satisfied,
                FailoverEligibility::RequiresWatermarkCoverage
            )
        );
        let ov = resolve_commit_policy(
            CommitPolicy::AckN(1),
            Some(CommitPolicy::Quorum),
            CollectionDataModel::Audit,
            HaIntent::Declared,
        )
        .unwrap();
        assert_eq!(
            (ov.effective, ov.source, ov.guardrail),
            (
                CommitPolicy::Quorum,
                ResolutionSource::CollectionOverride,
                GuardrailDisposition::Satisfied
            )
        );
        assert_eq!(
            resolve_commit_policy(
                CommitPolicy::AckN(1),
                Some(CommitPolicy::Quorum),
                CollectionDataModel::Vault,
                HaIntent::Declared
            ),
            resolve_commit_policy(
                CommitPolicy::AckN(1),
                Some(CommitPolicy::Quorum),
                CollectionDataModel::Vault,
                HaIntent::Declared
            )
        );

        let durable = resolve_commit_policy(
            CommitPolicy::AckN(2),
            None,
            CollectionDataModel::Queue,
            HaIntent::Declared,
        )
        .unwrap();
        assert!(
            durable.requires_durable_watermark()
                && durable.failover_eligibility() == FailoverEligibility::RequiresWatermarkCoverage
        );

        // Request override may strengthen floor but rejects weakening.
        let local_floor = resolve_commit_policy(
            CommitPolicy::Local,
            None,
            CollectionDataModel::Transactional,
            HaIntent::None,
        )
        .unwrap();
        let strengthened =
            resolve_request_commit_policy(local_floor, Some(CommitPolicy::Quorum)).unwrap();
        assert_eq!(
            (strengthened.effective, strengthened.source),
            (CommitPolicy::Quorum, ResolutionSource::RequestOverride)
        );

        let weak_err = resolve_request_commit_policy(def, Some(CommitPolicy::AckN(1))).unwrap_err();
        assert_eq!(
            weak_err,
            CommitPolicyViolation::RequestBelowResolvedFloor {
                floor: CommitPolicy::Quorum,
                requested: CommitPolicy::AckN(1)
            }
        );
        assert_eq!(weak_err.code(), "COMMIT_POLICY_BELOW_FLOOR");

        // Ephemeral/cache models allow Local & AckN(0) under HA with documented loss window.
        for m in LOCAL_ELIGIBLE {
            let r =
                resolve_commit_policy(CommitPolicy::Local, None, m, HaIntent::Declared).unwrap();
            assert_eq!(
                (
                    r.effective,
                    r.guardrail,
                    r.failover_eligibility(),
                    r.requires_durable_watermark()
                ),
                (
                    CommitPolicy::Local,
                    GuardrailDisposition::EphemeralLocalAllowed,
                    FailoverEligibility::LocalAckDataLossWindow,
                    false
                )
            );
            let r0 = resolve_commit_policy(
                CommitPolicy::Quorum,
                Some(CommitPolicy::AckN(0)),
                m,
                HaIntent::Declared,
            )
            .unwrap();
            assert_eq!(r0.guardrail, GuardrailDisposition::EphemeralLocalAllowed);
        }

        // Durable models reject Local & AckN(0) under HA, but allow them when HA is not declared.
        for m in DURABLE {
            let e_def = resolve_commit_policy(CommitPolicy::Local, None, m, HaIntent::Declared)
                .unwrap_err();
            assert_eq!(
                e_def,
                CommitPolicyViolation::DurableLocalUnderHa {
                    model: m,
                    source: ResolutionSource::ClusterDefault
                }
            );
            assert!(e_def.message().contains(m.label()));
            assert_eq!(
                resolve_commit_policy(
                    CommitPolicy::Quorum,
                    Some(CommitPolicy::AckN(0)),
                    m,
                    HaIntent::Declared
                )
                .unwrap_err(),
                CommitPolicyViolation::DurableLocalUnderHa {
                    model: m,
                    source: ResolutionSource::CollectionOverride
                }
            );
            let non_ha =
                resolve_commit_policy(CommitPolicy::Local, None, m, HaIntent::None).unwrap();
            assert_eq!(
                (non_ha.effective, non_ha.guardrail),
                (CommitPolicy::Local, GuardrailDisposition::NotApplicable)
            );
        }
    }
}
