#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::collections::HashMap;

use reddb::auth::vault::{Vault, VaultError, VaultState};
use reddb::auth::{ApiKey, Role, User, UserId};
use reddb::storage::engine::page::{Page, PageType, HEADER_SIZE};
use reddb::storage::engine::pager::{Pager, PagerConfig};

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn scratch_path(label: &str) -> (support::TempDataDir, std::path::PathBuf) {
    let dir = support::temp_data_dir(&format!("vault-chain-{label}"));
    let path = dir.join("vault.rdb");
    (dir, path)
}

fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn fat_state() -> VaultState {
    let now = now_ms();
    let mut users = Vec::with_capacity(2_000);
    let mut keys = Vec::with_capacity(2_000);
    for i in 0..2_000 {
        let username = format!("u{i:05}");
        users.push(User {
            username: username.clone(),
            tenant_id: None,
            password_hash: format!("argon2id$s{i:08x}$h{i:08x}"),
            scram_verifier: None,
            role: Role::Read,
            api_keys: vec![],
            created_at: now,
            updated_at: now,
            enabled: true,
        });
        keys.push((
            UserId::platform(username),
            ApiKey {
                key: format!("rk_{i:016x}"),
                name: format!("k{i}"),
                role: Role::Write,
                created_at: now,
                expires_at: None,
            },
        ));
    }
    VaultState {
        users,
        api_keys: keys,
        bootstrapped: true,
        master_secret: Some(vec![0x42; 32]),
        kv: HashMap::new(),
    }
}

fn corrupt_first_data_pointer(pager: &Pager, new_id: u32) {
    let absolute = HEADER_SIZE + 4 + 1 + 16 + 4 + 12 + 4;
    let mut page = pager.read_page_no_checksum(2).unwrap();
    let bytes = page.as_bytes_mut();
    bytes[absolute..absolute + 4].copy_from_slice(&new_id.to_le_bytes());
    pager.write_page_no_checksum(2, page).unwrap();
    pager.flush().unwrap();
}

fn corrupt_data_page_magic(pager: &Pager, page_id: u32) {
    let mut page = pager.read_page_no_checksum(page_id).unwrap();
    let bytes = page.as_bytes_mut();
    bytes[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(b"XXXX");
    pager.write_page_no_checksum(page_id, page).unwrap();
    pager.flush().unwrap();
}

fn read_first_data_pointer(pager: &Pager) -> u32 {
    let absolute = HEADER_SIZE + 4 + 1 + 16 + 4 + 12 + 4;
    let page = pager.read_page_no_checksum(2).unwrap();
    let b = page.as_bytes();
    u32::from_le_bytes(b[absolute..absolute + 4].try_into().unwrap())
}

#[test]
fn header_pointer_to_missing_page_returns_clear_error() {
    let (_dir, db_path) = scratch_path("missing-data");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    vault.save(&pager, &fat_state()).unwrap();

    let _ = vault.load(&pager).unwrap().expect("baseline load");

    let bogus_id = pager.page_count().unwrap() + 1024;
    corrupt_first_data_pointer(&pager, bogus_id);

    drop(vault);
    drop(pager);
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let err = vault.load(&pager).unwrap_err();
    match err {
        VaultError::Corrupt(_) | VaultError::Pager(_) => {}
        other => panic!("expected Corrupt/Pager error, got {other:?}"),
    }
}

#[test]
fn data_page_magic_corruption_returns_clear_error() {
    let (_dir, db_path) = scratch_path("bad-magic");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    vault.save(&pager, &fat_state()).unwrap();
    let first_data = read_first_data_pointer(&pager);
    assert!(
        first_data >= 3,
        "fat state should have produced at least one data page"
    );

    corrupt_data_page_magic(&pager, first_data);

    drop(vault);
    drop(pager);
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let err = vault.load(&pager).unwrap_err();
    match err {
        VaultError::Corrupt(msg) => {
            assert!(
                msg.contains("magic") || msg.contains("data page"),
                "expected magic-related error, got: {msg}"
            );
        }
        other => panic!("expected Corrupt error, got {other:?}"),
    }
}

#[test]
fn premature_terminator_with_outstanding_payload_fails() {
    let (_dir, db_path) = scratch_path("premature-end");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    vault.save(&pager, &fat_state()).unwrap();
    corrupt_first_data_pointer(&pager, 0);

    drop(vault);
    drop(pager);
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();
    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();

    let err = vault.load(&pager).unwrap_err();
    match err {
        VaultError::Corrupt(msg) => {
            assert!(
                msg.contains("prematurely") || msg.contains("next_id") || msg.contains("chain"),
                "expected chain-end error, got: {msg}"
            );
        }
        other => panic!("expected Corrupt error, got {other:?}"),
    }
}

#[test]
fn legacy_v1_vault_refuses_to_load() {
    let (_dir, db_path) = scratch_path("legacy-v1");
    let pager = Pager::open(&db_path, PagerConfig::default()).unwrap();

    while pager.page_count().unwrap() <= 2 {
        pager.allocate_page(PageType::Vault).unwrap();
    }

    let mut page = Page::new(PageType::Vault, 2);
    {
        let bytes = page.as_bytes_mut();
        bytes[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(b"RDVT");
        bytes[HEADER_SIZE + 4] = 1;
    }
    pager.write_page_no_checksum(2, page).unwrap();
    pager.flush().unwrap();

    let vault = Vault::with_certificate(&pager, TEST_CERTIFICATE).unwrap();
    let err = vault.load(&pager).unwrap_err();
    match err {
        VaultError::Corrupt(msg) => {
            assert!(
                msg.contains("legacy") && msg.contains("re-bootstrap"),
                "expected legacy-format guidance, got: {msg}"
            );
        }
        other => panic!("expected Corrupt error, got {other:?}"),
    }
}
