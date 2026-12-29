#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::replication::lease::{LeaseError, LeaseStore};
use reddb::storage::backend::LocalBackend;
use std::sync::Arc;

#[test]
fn second_promoter_is_refused_while_first_lease_alive() {
    let dir = support::temp_data_dir("chaos-promote-contended");
    let prefix = dir.to_string_lossy().to_string();
    let store = LeaseStore::new(Arc::new(LocalBackend)).with_prefix(prefix.clone());

    let lease_a = store
        .try_acquire("main", "writer-a", 60_000)
        .expect("first acquire");
    assert_eq!(lease_a.holder_id, "writer-a");
    assert_eq!(lease_a.generation, 1);

    let err = store
        .try_acquire("main", "writer-b", 60_000)
        .expect_err("second acquire must fail");
    match err {
        LeaseError::Held { current, .. } => {
            assert_eq!(current.holder_id, "writer-a");
            assert_eq!(current.generation, 1);
        }
        other => panic!("expected LeaseError::Held with writer-a, got {other:?}"),
    }

    let refreshed = store.refresh(&lease_a, 60_000).expect("refresh");
    assert_eq!(refreshed.generation, 1);
    assert!(refreshed.expires_at_ms >= lease_a.expires_at_ms);
}

#[test]
fn promote_after_lease_expiry_bumps_generation() {
    let dir = support::temp_data_dir("chaos-promote-expired");
    let prefix = dir.to_string_lossy().to_string();
    let store = LeaseStore::new(Arc::new(LocalBackend)).with_prefix(prefix.clone());

    let lease_a = store
        .try_acquire("main", "writer-a", 1)
        .expect("first acquire");
    std::thread::sleep(std::time::Duration::from_millis(10));

    let lease_b = store
        .try_acquire("main", "writer-b", 60_000)
        .expect("expired lease must be poachable");
    assert_eq!(lease_b.holder_id, "writer-b");
    assert_eq!(lease_b.generation, lease_a.generation + 1);
}
