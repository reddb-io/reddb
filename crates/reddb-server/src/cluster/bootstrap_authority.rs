//! Cluster bootstrap authority — fail-closed seam (ADR 0058).
//!
//! Cluster first boot needs a single authority for global auth, vault,
//! config, and policy. ADR 0058 makes that authority the reserved global
//! system range owner, fenced by lease/term and ownership epoch. No
//! concrete owner model is implemented yet, so this module is only the
//! runtime *seam*: it decides whether a cluster-shaped boot is allowed to
//! perform auth bootstrap, and fails closed whenever no concrete owner can
//! be proven.
//!
//! Three outcomes are deliberately preserved while the owner model is absent:
//!
//! * A boot that observes a durable, already-published bootstrap completion
//!   marker through the authority path returns
//!   [`BootstrapDisposition::AlreadyComplete`] *before* any other check.
//!   First boot is over: restarts and duplicate attempts are idempotent and
//!   must not recreate admins, reissue the vault, or reapply mutable config
//!   over operator changes (issue #1230). This holds for every shape,
//!   including a cluster, so a once-bootstrapped cluster observes completion
//!   instead of failing closed.
//! * Explicit `--no-auth` / `--dev` cluster-shaped boots remain allowed as
//!   a development carveout and skip every auth/bootstrap path. They must
//!   create no admin, vault, or bootstrap-complete state.
//! * Every other cluster-shaped boot that would create auth/bootstrap state
//!   (preset env, credentials, or a manifest) is rejected, because a
//!   symmetric member cannot prove that it — and not a peer — is the single
//!   writer of global auth state.
//!
//! Both the cluster *topology* default and an explicit cluster *storage
//! preset* resolve to [`DeployProfile::Cluster`], so the deploy profile is
//! the single signal this seam reads for "cluster-shaped".

use crate::cluster::ClusterVoterIdentity;
use crate::storage::DeployProfile;

/// Proof that this node currently holds the fenced ownership lease for the
/// reserved global system range (`system.global/0`, ADR 0058).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemRangeOwnerProof {
    pub owner_id: ClusterVoterIdentity,
    pub term: u64,
    pub ownership_epoch: u64,
    pub lease_valid: bool,
}

impl SystemRangeOwnerProof {
    pub const fn is_authoritative(&self) -> bool {
        self.lease_valid && self.term >= 1 && self.ownership_epoch >= 1
    }
}

/// The kind of auth bootstrap a boot is requesting, as classified from the
/// CLI/env contract. Used only to render a precise denial message; the
/// fail-closed decision does not depend on which variant is present.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthBootstrapInput {
    /// No auth bootstrap requested (e.g. the `simple` preset with no
    /// credentials and no manifest). A non-owner still must not write a
    /// per-node bootstrap-complete marker, so this is fail-closed too on a
    /// cluster-shaped boot.
    None,
    /// Auth bootstrap requested through the environment/preset surface:
    /// the `production`/`cloud`/`regulated` presets, or
    /// `REDDB_USERNAME` + `REDDB_PASSWORD`.
    Env,
    /// Auth bootstrap requested through `REDDB_BOOTSTRAP_MANIFEST`.
    Manifest,
}

impl AuthBootstrapInput {
    const fn describe(self) -> &'static str {
        match self {
            Self::None => "no explicit auth bootstrap input",
            Self::Env => "auth bootstrap env/preset input",
            Self::Manifest => "auth bootstrap manifest input",
        }
    }
}

/// What the boot path should do with auth bootstrap, once the authority
/// seam has authorized it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapDisposition {
    /// Proceed with ordinary local single-owner bootstrap. The local node
    /// is the sole authority for its own auth state (standalone,
    /// serverless, or primary-replica).
    ProceedLocal,
    /// Skip every auth/bootstrap path. Reached only by an explicit
    /// `--no-auth` / `--dev` boot; for a cluster shape this is the
    /// documented development carveout.
    SkipDevBypass,
    /// First boot already completed: a durable bootstrap completion marker
    /// is visible through the authority path. The caller must treat this as
    /// idempotent — rehydrate read-only state, but recreate no users,
    /// reissue no vault certificate, and reapply no mutable config over
    /// operator changes (issue #1230). Restarts and duplicate bootstrap
    /// attempts after completion land here, including on a cluster shape.
    AlreadyComplete,
}

/// `true` when this boot is cluster-shaped for the purpose of auth
/// bootstrap authority. Both the cluster topology default and an explicit
/// cluster storage preset land on [`DeployProfile::Cluster`].
pub const fn is_cluster_shaped(deploy_profile: DeployProfile) -> bool {
    matches!(deploy_profile, DeployProfile::Cluster)
}

/// Decide whether a boot may perform auth bootstrap.
///
/// Returns [`BootstrapDisposition`] when the boot is allowed to continue,
/// or an operator-facing error string when the cluster bootstrap authority
/// fails closed.
///
/// * When `already_completed` is `true` a durable bootstrap completion
///   marker is visible through the authority path, so this returns
///   [`BootstrapDisposition::AlreadyComplete`] before any other check. First
///   boot is over: the caller must be idempotent and recreate no global auth
///   state (issue #1230). This wins even for a cluster shape, so a restart of
///   a once-bootstrapped cluster observes completion instead of failing
///   closed.
/// * Any `--no-auth` / `--dev` boot returns [`BootstrapDisposition::SkipDevBypass`]:
///   the caller skips all auth/bootstrap state. For cluster shapes this is
///   the explicit development carveout from ADR 0058.
/// * A non-cluster boot returns [`BootstrapDisposition::ProceedLocal`]: the
///   local node is the only authority for its own auth state.
/// * A cluster-shaped, non-`--no-auth` boot with no completion marker is
///   rejected. There is no reserved global system range owner model yet, so
///   no member can prove it is the single writer of global
///   auth/vault/config/policy state.
pub fn authorize(
    deploy_profile: DeployProfile,
    no_auth: bool,
    input: AuthBootstrapInput,
    already_completed: bool,
) -> Result<BootstrapDisposition, String> {
    authorize_with_owner_proof(deploy_profile, no_auth, input, already_completed, None)
}

/// Decide whether a boot may perform auth bootstrap, optionally presenting a
/// live fenced ownership proof for the reserved global system range
/// (`system.global/0`, ADR 0058).
///
/// When `deploy_profile` is [`DeployProfile::Cluster`] and `no_auth` is false
/// and `already_completed` is false:
/// * A valid, non-expired [`SystemRangeOwnerProof`] (`term >= 1`,
///   `ownership_epoch >= 1`, `lease_valid == true`) authorizes the owner to
///   run first-boot global auth bootstrap ([`BootstrapDisposition::ProceedLocal`]).
/// * Absent, expired, or zero-term/zero-epoch proofs fail closed.
pub fn authorize_with_owner_proof(
    deploy_profile: DeployProfile,
    no_auth: bool,
    input: AuthBootstrapInput,
    already_completed: bool,
    owner_proof: Option<&SystemRangeOwnerProof>,
) -> Result<BootstrapDisposition, String> {
    if already_completed {
        return Ok(BootstrapDisposition::AlreadyComplete);
    }

    if no_auth {
        return Ok(BootstrapDisposition::SkipDevBypass);
    }

    if !is_cluster_shaped(deploy_profile) {
        return Ok(BootstrapDisposition::ProceedLocal);
    }

    if let Some(proof) = owner_proof {
        if proof.is_authoritative() {
            return Ok(BootstrapDisposition::ProceedLocal);
        }
        return Err(format!(
            "cluster bootstrap authority: refusing to run auth bootstrap on a \
             cluster-shaped boot ({}) — system range owner proof for {} is not \
             authoritative (term={}, ownership_epoch={}, lease_valid={}).",
            input.describe(),
            proof.owner_id,
            proof.term,
            proof.ownership_epoch,
            proof.lease_valid,
        ));
    }

    Err(format!(
        "cluster bootstrap authority: refusing to run auth bootstrap on a \
         cluster-shaped boot ({}) — no concrete authority owner is available. \
         The reserved global system range owner (ADR 0058) requires a valid \
         supervisor lease/term proof before creating global auth/vault/config/policy \
         state. Use --no-auth / --dev for a development cluster, or run auth \
         bootstrap on a non-cluster topology.",
        input.describe(),
    ))
}

/// Where cluster vault first boot must create or open its vault, and whether
/// the owner path may consume env/`_FILE` secret inputs.
///
/// Issue #1231 wires vault first boot through the bootstrap authority so the
/// vault, key material, and emitted certificate belong to the *real*
/// cluster-global auth store the authority model selected — never a scratch
/// or per-member-only database, which PRD #1227 explicitly forbids ("do not
/// mint a certificate from an emptyDir/scratch database and apply it to a
/// different real store").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VaultBootstrapPlan {
    /// Create or open the vault against the cluster-global auth store. The
    /// boot is the proven authority owner (or the only local authority), so
    /// the vault pages, key material, and certificate live in the real store
    /// and the certificate unseals that same store on restart.
    ///
    /// `consume_secret_inputs` is `true` only on the first write
    /// ([`BootstrapDisposition::ProceedLocal`]): the owner path reads the
    /// env/`_FILE` secret inputs, mints the certificate, and seals the real
    /// store. A restart that observes the durable completion marker
    /// ([`BootstrapDisposition::AlreadyComplete`]) sets it to `false`: the
    /// existing vault is opened and unsealed, but no secret input is consumed,
    /// so first boot is never re-run and the vault is never rotated. Because
    /// a non-owner cluster boot fails closed in [`authorize`] *before* any
    /// plan is produced, secret inputs are never consumed by a non-owner.
    OpenClusterGlobalStore { consume_secret_inputs: bool },
    /// Skip every vault/auth path — the explicit `--no-auth` / `--dev`
    /// development carveout. No vault is created or opened and no certificate
    /// is minted.
    SkipNoVault,
}

/// Map an authorized [`BootstrapDisposition`] to its cluster vault first-boot
/// plan. This is the single place that decides the vault target store and
/// whether secret inputs feed the owner path; callers must not re-derive it.
pub const fn plan_vault_bootstrap(disposition: BootstrapDisposition) -> VaultBootstrapPlan {
    match disposition {
        // First write of global auth state: the owner consumes secret inputs
        // and seals the real cluster-global store.
        BootstrapDisposition::ProceedLocal => VaultBootstrapPlan::OpenClusterGlobalStore {
            consume_secret_inputs: true,
        },
        // Restart after completion: open and unseal the existing real store,
        // but consume no secret input — never re-mint or rotate the vault.
        BootstrapDisposition::AlreadyComplete => VaultBootstrapPlan::OpenClusterGlobalStore {
            consume_secret_inputs: false,
        },
        // `--no-auth` / `--dev`: skip the vault entirely.
        BootstrapDisposition::SkipDevBypass => VaultBootstrapPlan::SkipNoVault,
    }
}

/// Authorize cluster vault first boot end to end: run the bootstrap authority
/// gate, then map the authorized disposition to its [`VaultBootstrapPlan`].
///
/// A cluster-shaped first boot with no proven owner fails closed in
/// [`authorize`] *before* any plan is produced, so no scratch or per-member
/// vault is ever minted and no secret input is consumed by a non-owner
/// (issue #1231). The owner path ([`VaultBootstrapPlan::OpenClusterGlobalStore`])
/// is the only outcome that creates or opens vault material, and it always
/// targets the real cluster-global auth store.
pub fn authorize_vault_bootstrap(
    deploy_profile: DeployProfile,
    no_auth: bool,
    input: AuthBootstrapInput,
    already_completed: bool,
) -> Result<VaultBootstrapPlan, String> {
    authorize(deploy_profile, no_auth, input, already_completed).map(plan_vault_bootstrap)
}

/// Authorize cluster vault first boot using a live fenced `system.global/0`
/// ownership proof (ADR 0058).
pub fn authorize_vault_bootstrap_with_owner_proof(
    deploy_profile: DeployProfile,
    no_auth: bool,
    input: AuthBootstrapInput,
    already_completed: bool,
    owner_proof: Option<&SystemRangeOwnerProof>,
) -> Result<VaultBootstrapPlan, String> {
    authorize_with_owner_proof(
        deploy_profile,
        no_auth,
        input,
        already_completed,
        owner_proof,
    )
    .map(plan_vault_bootstrap)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorize_and_vault_plans_enforce_cluster_fail_closed_and_idempotency() {
        let non_cluster = [
            DeployProfile::Embedded,
            DeployProfile::Serverless,
            DeployProfile::PrimaryReplica,
        ];
        for profile in non_cluster {
            assert!(!is_cluster_shaped(profile));
            assert_eq!(
                authorize(profile, false, AuthBootstrapInput::Env, false).unwrap(),
                BootstrapDisposition::ProceedLocal
            );
            assert_eq!(
                authorize(profile, false, AuthBootstrapInput::Env, true).unwrap(),
                BootstrapDisposition::AlreadyComplete
            );
            assert_eq!(
                authorize_vault_bootstrap(profile, false, AuthBootstrapInput::Env, false).unwrap(),
                VaultBootstrapPlan::OpenClusterGlobalStore {
                    consume_secret_inputs: true
                }
            );
        }

        // Dev bypass (`--no-auth`) works on both cluster & non-cluster when not completed,
        // but completion marker wins over dev bypass.
        assert_eq!(
            authorize(
                DeployProfile::Cluster,
                true,
                AuthBootstrapInput::None,
                false
            )
            .unwrap(),
            BootstrapDisposition::SkipDevBypass
        );
        assert_eq!(
            authorize(
                DeployProfile::Embedded,
                true,
                AuthBootstrapInput::Env,
                false
            )
            .unwrap(),
            BootstrapDisposition::SkipDevBypass
        );
        assert_eq!(
            authorize(DeployProfile::Cluster, true, AuthBootstrapInput::None, true).unwrap(),
            BootstrapDisposition::AlreadyComplete
        );

        // Cluster without proof fails closed on every input (both auth & vault),
        // while completion marker short-circuits idempotently for every input.
        for (input, needle) in [
            (AuthBootstrapInput::Env, "env/preset"),
            (AuthBootstrapInput::Manifest, "manifest"),
            (AuthBootstrapInput::None, "no concrete authority owner"),
        ] {
            let err = authorize(DeployProfile::Cluster, false, input, false).unwrap_err();
            assert!(
                err.contains("no concrete authority owner") && err.contains(needle),
                "got: {err}"
            );
            let verr =
                authorize_vault_bootstrap(DeployProfile::Cluster, false, input, false).unwrap_err();
            assert!(verr.contains("no concrete authority owner"), "got: {verr}");
            assert_eq!(
                authorize(DeployProfile::Cluster, false, input, true).unwrap(),
                BootstrapDisposition::AlreadyComplete
            );
        }

        // Plan mapping table + completed cluster restart unseal-only plan.
        assert_eq!(
            plan_vault_bootstrap(BootstrapDisposition::ProceedLocal),
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: true
            }
        );
        assert_eq!(
            plan_vault_bootstrap(BootstrapDisposition::AlreadyComplete),
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: false
            }
        );
        assert_eq!(
            plan_vault_bootstrap(BootstrapDisposition::SkipDevBypass),
            VaultBootstrapPlan::SkipNoVault
        );
        assert_eq!(
            authorize_vault_bootstrap(
                DeployProfile::Cluster,
                false,
                AuthBootstrapInput::Manifest,
                true
            )
            .unwrap(),
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: false
            }
        );
    }

    #[test]
    fn system_range_owner_proof_authorizes_valid_and_rejects_invalid_proofs() {
        let owner_id = ClusterVoterIdentity::from_certificate_subject("CN=node-1").unwrap();
        let valid = SystemRangeOwnerProof {
            owner_id: owner_id.clone(),
            term: 2,
            ownership_epoch: 1,
            lease_valid: true,
        };
        assert_eq!(
            authorize_with_owner_proof(
                DeployProfile::Cluster,
                false,
                AuthBootstrapInput::Env,
                false,
                Some(&valid)
            )
            .unwrap(),
            BootstrapDisposition::ProceedLocal
        );
        assert_eq!(
            authorize_vault_bootstrap_with_owner_proof(
                DeployProfile::Cluster,
                false,
                AuthBootstrapInput::Env,
                false,
                Some(&valid)
            )
            .unwrap(),
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: true
            }
        );

        for (term, ownership_epoch, lease_valid) in [(2, 1, false), (0, 1, true), (2, 0, true)] {
            let bad = SystemRangeOwnerProof {
                owner_id: owner_id.clone(),
                term,
                ownership_epoch,
                lease_valid,
            };
            let err = authorize_with_owner_proof(
                DeployProfile::Cluster,
                false,
                AuthBootstrapInput::Env,
                false,
                Some(&bad),
            )
            .unwrap_err();
            assert!(err.contains("not authoritative"), "got: {err}");
        }
    }

    #[test]
    fn owner_certificate_unseals_real_store_and_scratch_certificate_fails() {
        use crate::auth::vault::{KeyPair, Vault, VaultState};
        use crate::storage::engine::pager::{Pager, PagerConfig};
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let plan = authorize_vault_bootstrap(
            DeployProfile::PrimaryReplica,
            false,
            AuthBootstrapInput::Env,
            false,
        )
        .unwrap();
        assert_eq!(
            plan,
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: true
            }
        );

        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_dir =
            std::env::temp_dir().join(format!("reddb_cluster_vault_{}_{id}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let pager = Pager::open(&tmp_dir.join("cluster.rdb"), PagerConfig::default()).unwrap();

        let owner = KeyPair::generate();
        let vault = Vault::with_certificate_bytes(&pager, &owner.certificate).unwrap();
        vault
            .save(
                &pager,
                &VaultState {
                    users: vec![],
                    api_keys: vec![],
                    bootstrapped: true,
                    master_secret: Some(owner.master_secret.clone()),
                    kv: std::collections::HashMap::new(),
                },
            )
            .unwrap();

        // Owner cert unseals the real store on restart; a scratch cert cannot.
        assert_eq!(
            plan_vault_bootstrap(BootstrapDisposition::AlreadyComplete),
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: false
            }
        );
        let reopened = Vault::with_certificate(&pager, &owner.certificate_hex()).unwrap();
        let loaded = reopened.load(&pager).unwrap().unwrap();
        assert!(loaded.bootstrapped && loaded.master_secret.as_ref() == Some(&owner.master_secret));

        let scratch = KeyPair::generate();
        let scratch_vault = Vault::with_certificate_bytes(&pager, &scratch.certificate).unwrap();
        assert!(scratch_vault.load(&pager).is_err());

        drop(pager);
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
