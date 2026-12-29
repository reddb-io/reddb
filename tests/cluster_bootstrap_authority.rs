use reddb::auth::vault::{KeyPair, Vault, VaultState};
use reddb::auth::{Role, User};
use reddb::cluster::{
    authorize_cluster_bootstrap, authorize_vault_bootstrap, AuthBootstrapInput,
    BootstrapDisposition, VaultBootstrapPlan,
};
use reddb::operational_bootstrap::{resolve_operational_bootstrap, OperationalBootstrapInput};
use reddb::storage::engine::pager::{Pager, PagerConfig};
use reddb::storage::{DeployProfile, StorageDeployPreset};

fn cluster_topology_profile() -> DeployProfile {
    let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
        topology: Some("cluster".to_string()),
        ..Default::default()
    })
    .expect("cluster topology resolves");
    plan.storage_profile.deploy_profile
}

#[test]
fn cluster_topology_path_is_cluster_shaped() {
    assert_eq!(cluster_topology_profile(), DeployProfile::Cluster);
}

#[test]
fn cluster_storage_preset_path_is_cluster_shaped() {
    assert_eq!(
        StorageDeployPreset::Cluster.selection().deploy_profile,
        DeployProfile::Cluster
    );
}

#[test]
fn cluster_topology_env_bootstrap_fails_closed() {
    let err = authorize_cluster_bootstrap(
        cluster_topology_profile(),
        false,
        AuthBootstrapInput::Env,
        false,
    )
    .expect_err("cluster topology must fail closed for env auth bootstrap");
    assert!(err.contains("no concrete authority owner"), "got: {err}");
}

#[test]
fn cluster_topology_manifest_bootstrap_fails_closed() {
    let err = authorize_cluster_bootstrap(
        cluster_topology_profile(),
        false,
        AuthBootstrapInput::Manifest,
        false,
    )
    .expect_err("cluster topology must fail closed for manifest auth bootstrap");
    assert!(err.contains("no concrete authority owner"), "got: {err}");
}

#[test]
fn cluster_storage_preset_env_bootstrap_fails_closed() {
    let profile = StorageDeployPreset::Cluster.selection().deploy_profile;
    let err = authorize_cluster_bootstrap(profile, false, AuthBootstrapInput::Env, false)
        .expect_err("cluster storage preset must fail closed for env auth bootstrap");
    assert!(err.contains("no concrete authority owner"), "got: {err}");
}

#[test]
fn cluster_storage_preset_manifest_bootstrap_fails_closed() {
    let profile = StorageDeployPreset::Cluster.selection().deploy_profile;
    let err = authorize_cluster_bootstrap(profile, false, AuthBootstrapInput::Manifest, false)
        .expect_err("cluster storage preset must fail closed for manifest auth bootstrap");
    assert!(err.contains("no concrete authority owner"), "got: {err}");
}

#[test]
fn cluster_no_auth_dev_bypass_is_allowed_and_skips_bootstrap() {
    for profile in [
        cluster_topology_profile(),
        StorageDeployPreset::Cluster.selection().deploy_profile,
    ] {
        let disposition =
            authorize_cluster_bootstrap(profile, true, AuthBootstrapInput::None, false).unwrap();
        assert_eq!(
            disposition,
            BootstrapDisposition::SkipDevBypass,
            "cluster --no-auth must skip every auth/bootstrap path"
        );
    }
}

#[test]
fn non_cluster_topology_still_bootstraps_locally() {
    let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
        topology: Some("standalone".to_string()),
        ..Default::default()
    })
    .expect("standalone topology resolves");
    let disposition = authorize_cluster_bootstrap(
        plan.storage_profile.deploy_profile,
        false,
        AuthBootstrapInput::Env,
        false,
    )
    .unwrap();
    assert_eq!(disposition, BootstrapDisposition::ProceedLocal);
}

#[test]
fn cluster_topology_reports_completion_instead_of_failing_closed() {
    let disposition = authorize_cluster_bootstrap(
        cluster_topology_profile(),
        false,
        AuthBootstrapInput::Manifest,
        true,
    )
    .expect("a completed cluster restart must not fail closed");
    assert_eq!(disposition, BootstrapDisposition::AlreadyComplete);
}

#[test]
fn duplicate_bootstrap_after_completion_is_idempotent_across_shapes() {
    for profile in [
        cluster_topology_profile(),
        StorageDeployPreset::Cluster.selection().deploy_profile,
    ] {
        for input in [
            AuthBootstrapInput::None,
            AuthBootstrapInput::Env,
            AuthBootstrapInput::Manifest,
        ] {
            let disposition = authorize_cluster_bootstrap(profile, false, input, true).unwrap();
            assert_eq!(
                disposition,
                BootstrapDisposition::AlreadyComplete,
                "duplicate bootstrap after completion must be idempotent"
            );
        }
    }
}

#[test]
fn non_cluster_restart_after_completion_is_idempotent() {
    let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
        topology: Some("standalone".to_string()),
        ..Default::default()
    })
    .expect("standalone topology resolves");
    let disposition = authorize_cluster_bootstrap(
        plan.storage_profile.deploy_profile,
        false,
        AuthBootstrapInput::Env,
        true,
    )
    .unwrap();
    assert_eq!(disposition, BootstrapDisposition::AlreadyComplete);
}

#[test]
fn cluster_first_boot_vault_plan_fails_closed_for_every_input() {
    for profile in [
        cluster_topology_profile(),
        StorageDeployPreset::Cluster.selection().deploy_profile,
    ] {
        for input in [
            AuthBootstrapInput::None,
            AuthBootstrapInput::Env,
            AuthBootstrapInput::Manifest,
        ] {
            let err = authorize_vault_bootstrap(profile, false, input, false).unwrap_err();
            assert!(
                err.contains("no concrete authority owner"),
                "cluster first-boot vault must fail closed, got: {err}"
            );
        }
    }
}

#[test]
fn completed_cluster_restart_unseals_real_store_without_secrets() {
    for profile in [
        cluster_topology_profile(),
        StorageDeployPreset::Cluster.selection().deploy_profile,
    ] {
        let plan =
            authorize_vault_bootstrap(profile, false, AuthBootstrapInput::Manifest, true).unwrap();
        assert_eq!(
            plan,
            VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: false,
            },
            "completed cluster restart must unseal the real store without secrets"
        );
    }
}

#[test]
fn non_cluster_owner_first_boot_opens_real_store_and_consumes_secrets() {
    let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
        topology: Some("standalone".to_string()),
        ..Default::default()
    })
    .expect("standalone topology resolves");
    let vault_plan = authorize_vault_bootstrap(
        plan.storage_profile.deploy_profile,
        false,
        AuthBootstrapInput::Env,
        false,
    )
    .unwrap();
    assert_eq!(
        vault_plan,
        VaultBootstrapPlan::OpenClusterGlobalStore {
            consume_secret_inputs: true,
        }
    );
}

#[test]
fn dev_bypass_cluster_boot_skips_the_vault() {
    for profile in [
        cluster_topology_profile(),
        StorageDeployPreset::Cluster.selection().deploy_profile,
    ] {
        let plan =
            authorize_vault_bootstrap(profile, true, AuthBootstrapInput::None, false).unwrap();
        assert_eq!(plan, VaultBootstrapPlan::SkipNoVault);
    }
}

use std::sync::{Arc, Barrier};
use std::thread;

const CLUSTER_MEMBERS: usize = 16;

fn race<T, F>(members: usize, body: F) -> Vec<T>
where
    T: Send + 'static,
    F: Fn(usize) -> T + Send + Sync + 'static,
{
    let barrier = Arc::new(Barrier::new(members));
    let body = Arc::new(body);
    let handles: Vec<_> = (0..members)
        .map(|member| {
            let barrier = Arc::clone(&barrier);
            let body = Arc::clone(&body);
            thread::spawn(move || {
                barrier.wait();
                body(member)
            })
        })
        .collect();
    handles
        .into_iter()
        .map(|h| h.join().expect("member thread panicked"))
        .collect()
}

fn cluster_vault_pager(label: &str) -> (Pager, std::path::PathBuf) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_dir = std::env::temp_dir().join(format!(
        "reddb_cluster_drill_{label}_{}_{}",
        std::process::id(),
        id
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let pager = Pager::open(&tmp_dir.join("cluster.rdb"), PagerConfig::default()).unwrap();
    (pager, tmp_dir)
}

fn completed_owner_state(certificate_master: &[u8]) -> VaultState {
    let admin = User {
        username: "admin".into(),
        tenant_id: None,
        password_hash: "argon2id$seal$admin".into(),
        scram_verifier: None,
        role: Role::Admin,
        api_keys: vec![],
        created_at: 1,
        updated_at: 1,
        enabled: true,
    };
    let operator = User {
        username: "operator".into(),
        tenant_id: None,
        password_hash: "argon2id$seal$operator".into(),
        scram_verifier: None,
        role: Role::Write,
        api_keys: vec![],
        created_at: 2,
        updated_at: 2,
        enabled: true,
    };
    let mut kv = std::collections::HashMap::new();
    kv.insert("red.secret.policy.default".into(), "allow-admin".into());
    kv.insert("red.secret.policy.readonly".into(), "deny-write".into());
    VaultState {
        users: vec![admin, operator],
        api_keys: vec![],
        bootstrapped: true,
        master_secret: Some(certificate_master.to_vec()),
        kv,
    }
}

#[test]
fn concurrent_cluster_first_boot_elects_no_owner_and_writes_no_divergent_state() {
    let profile = cluster_topology_profile();
    let outcomes = race(CLUSTER_MEMBERS, move |_member| {
        authorize_cluster_bootstrap(profile, false, AuthBootstrapInput::Env, false)
    });

    let owners = outcomes.iter().filter(|o| o.is_ok()).count();
    assert_eq!(
        owners, 0,
        "no symmetric member may self-elect as the bootstrap owner under a race"
    );
    for outcome in &outcomes {
        let err = outcome.as_ref().unwrap_err();
        assert!(
            err.contains("no concrete authority owner"),
            "every racing member must fail closed, got: {err}"
        );
    }
}

#[test]
fn concurrent_cluster_first_boot_vault_mints_no_scratch_and_consumes_no_secret() {
    let profile = cluster_topology_profile();
    for input in [
        AuthBootstrapInput::None,
        AuthBootstrapInput::Env,
        AuthBootstrapInput::Manifest,
    ] {
        let outcomes = race(CLUSTER_MEMBERS, move |_member| {
            authorize_vault_bootstrap(profile, false, input, false)
        });
        for outcome in &outcomes {
            let err = outcome.as_ref().unwrap_err();
            assert!(
                err.contains("no concrete authority owner"),
                "racing vault first boot must mint no scratch vault, got: {err}"
            );
        }
    }
}

#[test]
fn concurrent_attempts_after_completion_converge_idempotently() {
    let profile = cluster_topology_profile();
    let auth = race(CLUSTER_MEMBERS, move |_member| {
        authorize_cluster_bootstrap(profile, false, AuthBootstrapInput::Manifest, true)
    });
    for outcome in &auth {
        assert_eq!(
            outcome.as_ref().unwrap(),
            &BootstrapDisposition::AlreadyComplete,
            "every post-completion member must converge on the completed state"
        );
    }

    let vault = race(CLUSTER_MEMBERS, move |_member| {
        authorize_vault_bootstrap(profile, false, AuthBootstrapInput::Manifest, true)
    });
    for outcome in &vault {
        assert_eq!(
            outcome.as_ref().unwrap(),
            &VaultBootstrapPlan::OpenClusterGlobalStore {
                consume_secret_inputs: false,
            },
            "post-completion members unseal the shared store without rotating it"
        );
    }
}

#[test]
fn restart_after_cluster_bootstrap_preserves_vault_admins_policies_and_marker() {
    let (pager, tmp_dir) = cluster_vault_pager("restart");

    let kp = KeyPair::generate();
    let owner_state = completed_owner_state(&kp.master_secret);
    let vault = Vault::with_certificate_bytes(&pager, &kp.certificate).unwrap();
    vault.save(&pager, &owner_state).unwrap();

    let restart_plan = authorize_vault_bootstrap(
        cluster_topology_profile(),
        false,
        AuthBootstrapInput::Manifest,
        true,
    )
    .unwrap();
    assert_eq!(
        restart_plan,
        VaultBootstrapPlan::OpenClusterGlobalStore {
            consume_secret_inputs: false,
        }
    );

    let reopened = Vault::with_certificate(&pager, &kp.certificate_hex()).unwrap();
    let loaded = reopened.load(&pager).unwrap().unwrap();

    assert!(
        loaded.bootstrapped,
        "completion marker must survive restart"
    );
    assert_eq!(
        loaded.master_secret.as_deref(),
        Some(kp.master_secret.as_slice()),
        "the same certificate/master-secret relationship must survive restart"
    );

    let mut admins: Vec<_> = loaded
        .users
        .iter()
        .filter(|u| matches!(u.role, Role::Admin))
        .map(|u| u.username.clone())
        .collect();
    admins.sort();
    assert_eq!(admins, vec!["admin".to_string()], "admin user must persist");
    assert_eq!(loaded.users.len(), 2, "no bootstrap user may be dropped");

    assert_eq!(
        loaded
            .kv
            .get("red.secret.policy.default")
            .map(String::as_str),
        Some("allow-admin"),
        "default policy material must persist unchanged"
    );
    assert_eq!(
        loaded
            .kv
            .get("red.secret.policy.readonly")
            .map(String::as_str),
        Some("deny-write"),
        "default policy material must persist unchanged"
    );

    drop(pager);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn duplicate_bootstrap_after_completion_rotates_no_credential_and_overwrites_no_config() {
    let (pager, tmp_dir) = cluster_vault_pager("duplicate");

    let kp = KeyPair::generate();
    let original = completed_owner_state(&kp.master_secret);
    let vault = Vault::with_certificate_bytes(&pager, &kp.certificate).unwrap();
    vault.save(&pager, &original).unwrap();

    let dup_plan = authorize_vault_bootstrap(
        cluster_topology_profile(),
        false,
        AuthBootstrapInput::Manifest,
        true,
    )
    .unwrap();
    assert_eq!(
        dup_plan,
        VaultBootstrapPlan::OpenClusterGlobalStore {
            consume_secret_inputs: false,
        },
        "a duplicate boot must not consume secret inputs (no rotation)"
    );

    let reopened = Vault::with_certificate(&pager, &kp.certificate_hex()).unwrap();
    let after = reopened.load(&pager).unwrap().unwrap();
    assert_eq!(
        after.master_secret.as_deref(),
        Some(kp.master_secret.as_slice()),
        "duplicate boot must not rotate the certificate/master secret"
    );
    assert!(after.bootstrapped, "completion marker must not be cleared");
    let user_ident = |s: &VaultState| {
        let mut idents: Vec<_> = s
            .users
            .iter()
            .map(|u| (u.username.clone(), u.role.as_str(), u.enabled))
            .collect();
        idents.sort();
        idents
    };
    assert_eq!(
        user_ident(&after),
        user_ident(&original),
        "duplicate boot must overwrite no admin/operator user"
    );
    assert_eq!(
        after.kv, original.kv,
        "duplicate boot must overwrite no default policy material"
    );

    drop(pager);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn cluster_no_auth_boot_creates_no_admin_vault_or_policy_state() {
    for profile in [
        cluster_topology_profile(),
        StorageDeployPreset::Cluster.selection().deploy_profile,
    ] {
        let auth = race(CLUSTER_MEMBERS, move |_member| {
            authorize_cluster_bootstrap(profile, true, AuthBootstrapInput::None, false)
        });
        for outcome in &auth {
            assert_eq!(
                outcome.as_ref().unwrap(),
                &BootstrapDisposition::SkipDevBypass,
                "cluster --no-auth must skip every auth/bootstrap path"
            );
        }

        let vault = race(CLUSTER_MEMBERS, move |_member| {
            authorize_vault_bootstrap(profile, true, AuthBootstrapInput::None, false)
        });
        for outcome in &vault {
            assert_eq!(
                outcome.as_ref().unwrap(),
                &VaultBootstrapPlan::SkipNoVault,
                "cluster --no-auth must open no vault and mint no certificate"
            );
        }
    }
}
