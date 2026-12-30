#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{
    provision_shm, read_shm_header, set_shm_provisioning_enabled, shm_path_for,
    shm_provisioning_enabled, ShmProvisionState, SHM_FILE_SIZE, SHM_HEADER_SIZE, SHM_MAGIC,
    SHM_VERSION,
};

fn reset_policy() {
    set_shm_provisioning_enabled(false);
    std::env::remove_var("REDDB_SHM_PROVISION");
}

#[test]
fn provisioning_disabled_by_default() {
    let _g = crate::config_tier_shared::tier_state_lock();
    reset_policy();
    assert!(!shm_provisioning_enabled());
    set_shm_provisioning_enabled(true);
    assert!(shm_provisioning_enabled());
    reset_policy();
}

#[test]
fn provision_creates_shm_with_canonical_header() {
    let _g = crate::config_tier_shared::tier_state_lock();
    let data = support::temp_db_file("shm-create");

    let handle = provision_shm(&data).expect("");
    let shm_path = shm_path_for(&data);

    assert_eq!(handle.state, ShmProvisionState::Created);
    assert!(shm_path.exists());
    let meta = std::fs::metadata(&shm_path).expect("");
    assert_eq!(meta.len(), SHM_FILE_SIZE);

    let bytes = std::fs::read(&shm_path).expect("");
    assert!(bytes.len() >= SHM_HEADER_SIZE);
    assert_eq!(&bytes[0..8], SHM_MAGIC);

    let header = read_shm_header(&data).expect("").expect("");
    assert_eq!(header.version, SHM_VERSION);
    assert_eq!(header.owner_pid, std::process::id());
    assert_eq!(header.generation, 1);
    assert_eq!(header.reader_count, 0);

    drop(handle);
}

#[test]
fn reopen_by_same_process_attaches_without_bumping_generation() {
    let _g = crate::config_tier_shared::tier_state_lock();
    let data = support::temp_db_file("shm-reattach");

    let first = provision_shm(&data).expect("");
    let gen_after_create = first.generation();
    drop(first);

    let second = provision_shm(&data).expect("");
    assert_eq!(second.state, ShmProvisionState::AttachedToLiveOwner);
    assert_eq!(second.generation(), gen_after_create);
}

#[test]
fn multiple_readers_can_attach_concurrently() {
    let _g = crate::config_tier_shared::tier_state_lock();
    let data = support::temp_db_file("shm-readers");

    let mut owner = provision_shm(&data).expect("");
    let count_a = owner.attach_reader().expect("");
    let count_b = owner.attach_reader().expect("");
    let count_c = owner.attach_reader().expect("");

    assert_eq!(count_a, 1);
    assert_eq!(count_b, 2);
    assert_eq!(count_c, 3);

    let header = read_shm_header(&data).expect("").expect("");
    assert_eq!(header.reader_count, 3);

    let after_detach = owner.detach_reader().expect("");
    assert_eq!(after_detach, 2);
}

#[test]
fn crash_of_prior_owner_is_detected_and_state_cleaned() {
    let _g = crate::config_tier_shared::tier_state_lock();
    let data = support::temp_db_file("shm-crash");
    let mut handle = provision_shm(&data).expect("");
    handle.attach_reader().expect("");
    drop(handle);
    let shm_path = shm_path_for(&data);
    let mut bytes = std::fs::read(&shm_path).expect("");
    let dead_pid: u32 = i32::MAX as u32;
    bytes[12..16].copy_from_slice(&dead_pid.to_le_bytes());
    let mut acc: u64 = 0xcbf29ce484222325;
    for &b in &bytes[..56] {
        acc ^= b as u64;
        acc = acc.wrapping_mul(0x100000001b3);
    }
    bytes[56..64].copy_from_slice(&acc.to_le_bytes());
    std::fs::write(&shm_path, &bytes).expect("");
    let pre = read_shm_header(&data).expect("").expect("");
    assert_eq!(pre.owner_pid, dead_pid);
    assert!(pre.reader_count >= 1);
    let prior_gen = pre.generation;
    let recovered = provision_shm(&data).expect("");
    assert_eq!(recovered.state, ShmProvisionState::RecoveredFromCrash);
    assert_eq!(recovered.header.owner_pid, std::process::id());
    assert_eq!(recovered.header.reader_count, 0);
    assert!(recovered.header.generation > prior_gen);
}

#[test]
fn corrupt_header_is_healed_in_place() {
    let _g = crate::config_tier_shared::tier_state_lock();
    let data = support::temp_db_file("shm-corrupt");
    let shm_path = shm_path_for(&data);
    std::fs::write(&shm_path, b"not-a-valid-shm-header").expect("");

    let healed = provision_shm(&data).expect("");
    assert_eq!(healed.state, ShmProvisionState::HealedCorruptHeader);
    assert_eq!(healed.header.owner_pid, std::process::id());

    let header = read_shm_header(&data).expect("").expect("");
    assert_eq!(header.version, SHM_VERSION);
}
