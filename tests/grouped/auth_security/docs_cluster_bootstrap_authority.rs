const FIRST_BOOT: &str = include_str!("../../../docs/legacy/deployment/first-boot.md");

fn assert_contains(haystack: &str, needle: &str) {
    assert!(haystack.contains(needle));
}

#[test]
fn first_boot_page_describes_idempotent_cluster_bootstrap() {
    for required in [
        "current lease/term owner",
        "compare-and-set guarded and idempotent",
        "rolls matching partial state forward",
        "wait, forward/redirect",
        "owner applies it as the initial global policy source",
    ] {
        assert_contains(FIRST_BOOT, required);
    }
}

#[test]
fn first_boot_page_points_cluster_bootstrap_at_reserved_range_owner() {
    for required in [
        "Cluster auth/vault/config/policy first boot uses the reserved global system range owner",
        "The reserved range stores global auth, vault, config, policy state, and `system.bootstrap.completed`",
        "Non-owner members must not run presets, create initial admins, or initialize vault material",
        "Anonymous `--no-auth` / `--dev` cluster-shaped boot remains an explicit development carveout",
    ] {
        assert_contains(FIRST_BOOT, required);
    }
}
