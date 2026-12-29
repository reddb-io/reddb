#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::time::Instant;

use reddb::auth::vault::{Vault, VaultState};
use reddb::auth::{ApiKey, Role, User, UserId};
use reddb::storage::engine::pager::{Pager, PagerConfig};

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn scratch_path(label: &str) -> (support::TempDataDir, std::path::PathBuf) {
    let dir = support::temp_data_dir(&format!("vault-capacity-{label}"));
    let path = dir.join("vault.rdb");
    (dir, path)
}

fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn synth_state(n: usize) -> VaultState {
    let now = now_ms();
    let mut users = Vec::with_capacity(n);
    let mut api_keys = Vec::with_capacity(n);
    for i in 0..n {
        let username = format!("user-{i:06}");
        users.push(User {
            username: username.clone(),
            tenant_id: None,
            password_hash: format!("argon2id$salt-{i:08x}$hash-{i:08x}"),
            scram_verifier: None,
            role: if i % 7 == 0 { Role::Admin } else { Role::Read },
            api_keys: Vec::new(),
            created_at: now,
            updated_at: now + i as u128,
            enabled: i % 3 != 0,
        });
        api_keys.push((
            UserId::platform(username),
            ApiKey {
                key: format!("rk_{i:016x}"),
                name: format!("token-{i}"),
                role: Role::Write,
                created_at: now,
                expires_at: None,
            },
        ));
    }
    VaultState {
        users,
        api_keys,
        bootstrapped: true,
        master_secret: Some(vec![0xAA; 32]),
        kv: HashMap::new(),
    }
}

fn assert_states_eq(a: &VaultState, b: &VaultState) {
    assert_eq!(a.bootstrapped, b.bootstrapped);
    assert_eq!(a.master_secret, b.master_secret);
    assert_eq!(a.users.len(), b.users.len(), "user count mismatch");
    assert_eq!(
        a.api_keys.len(),
        b.api_keys.len(),
        "api_keys count mismatch"
    );

    for (l, r) in a.users.iter().zip(b.users.iter()) {
        assert_eq!(l.username, r.username);
        assert_eq!(l.password_hash, r.password_hash);
        assert_eq!(l.role, r.role);
        assert_eq!(l.enabled, r.enabled);
        assert_eq!(l.created_at, r.created_at);
        assert_eq!(l.updated_at, r.updated_at);
    }

    let key_for = |id: &UserId, k: &ApiKey| {
        let tenant = id.tenant.clone().unwrap_or_default();
        format!("{}:{}:{}", tenant, id.username, k.key)
    };
    let mut left: Vec<_> = a.api_keys.iter().collect();
    let mut right: Vec<_> = b.api_keys.iter().collect();
    left.sort_by_key(|x| key_for(&x.0, &x.1));
    right.sort_by_key(|x| key_for(&x.0, &x.1));
    for ((u1, k1), (u2, k2)) in left.iter().zip(right.iter()) {
        assert_eq!(u1.username, u2.username);
        assert_eq!(u1.tenant, u2.tenant);
        assert_eq!(k1.key, k2.key);
        assert_eq!(k1.name, k2.name);
        assert_eq!(k1.role, k2.role);
    }
}

#[test]
fn vault_round_trip_5000_users() {
    let (_dir, db_path) = scratch_path("5k");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();

    let state = synth_state(5_000);
    let serialized_len = state.serialize().len();

    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let pages_before = pager.page_count().unwrap();
    let save_t = Instant::now();
    vault.save(&pager, &state).unwrap();
    let save_ms = save_t.elapsed().as_millis();
    let pages_after_save = pager.page_count().unwrap();

    assert!(
        pages_after_save > pages_before,
        "page_count must grow when saving {} users (before={}, after={})",
        state.users.len(),
        pages_before,
        pages_after_save
    );

    drop(vault);
    drop(pager);
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let load_t = Instant::now();
    let loaded = vault.load(&pager).unwrap().expect("vault must load");
    let load_ms = load_t.elapsed().as_millis();

    assert_states_eq(&state, &loaded);

    let pages_total = pager.page_count().unwrap();
    eprintln!(
        "5000 users -> plaintext {} bytes, {} pages total, save {} ms, load {} ms",
        serialized_len, pages_total, save_ms, load_ms
    );
}

#[test]
fn vault_grows_and_shrinks_monotonically() {
    let (_dir, db_path) = scratch_path("growshrink");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let small = synth_state(10);
    vault.save(&pager, &small).unwrap();
    let pc_small = pager.page_count().unwrap();

    let big = synth_state(2_000);
    vault.save(&pager, &big).unwrap();
    let pc_big = pager.page_count().unwrap();
    assert!(
        pc_big > pc_small,
        "page_count should grow from small to big (small={pc_small}, big={pc_big})"
    );

    let loaded_big = vault.load(&pager).unwrap().expect("must load big state");
    assert_states_eq(&big, &loaded_big);

    vault.save(&pager, &small).unwrap();
    let pc_small_again = pager.page_count().unwrap();
    let loaded_small = vault.load(&pager).unwrap().expect("must load shrunk state");
    assert_states_eq(&small, &loaded_small);

    vault.save(&pager, &big).unwrap();
    let pc_big_again = pager.page_count().unwrap();
    assert!(
        pc_big_again <= pc_big + 1,
        "page_count must not grow on second big save (was {pc_big}, now {pc_big_again}); \
         freelist isn't reclaiming surplus chain pages"
    );

    eprintln!(
        "grow/shrink: small={pc_small} pages, big={pc_big} pages, small_again={pc_small_again} pages, big_again={pc_big_again} pages"
    );
}

#[test]
fn vault_single_user_fits_in_header_page() {
    let (_dir, db_path) = scratch_path("single");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let state = synth_state(1);
    vault.save(&pager, &state).unwrap();

    let pages_after = pager.page_count().unwrap();
    assert_eq!(
        pages_after, 67,
        "one-user vault should not allocate any data pages; got page_count={pages_after}"
    );

    let loaded = vault.load(&pager).unwrap().unwrap();
    assert_states_eq(&state, &loaded);
}
