#![cfg(feature = "backend-s3")]
//! Opt-in provider qualification for the S3 compare-and-swap contract.
//!
//! Runs RedDB's own `S3Backend` and `LeaseStore` against a real
//! S3-compatible endpoint (R2, OCI S3 compatibility, ...). Every object is
//! written under a unique run prefix and deleted at the end.

use reddb_server::replication::lease::{LeaseError, LeaseStore};
use reddb_server::storage::backend::{
    AtomicRemoteBackend, BackendError, ConditionalDelete, ConditionalPut, RemoteBackend, S3Backend,
    S3Config,
};
use serde::Deserialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const CONTENDERS: usize = 4;
const ROUNDS: usize = 8;
const ELECTED_TTL_MS: u64 = 2_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveFixture {
    endpoint: String,
    bucket: String,
    region: String,
    prefix: String,
    /// Rotating temporary credentials (`S3Backend::with_credentials_file` schema).
    credentials_file: Option<PathBuf>,
    /// Static keys: `{"access_key_id": "...", "secret_access_key": "..."}`.
    static_credentials_file: Option<PathBuf>,
}

#[derive(Deserialize)]
struct StaticCredentials {
    access_key_id: String,
    secret_access_key: String,
}

fn fixture() -> LiveFixture {
    let path = std::env::var("REDDB_S3_CAS_FIXTURE").expect("explicit fixture path");
    let fixture: LiveFixture =
        serde_json::from_slice(&fs::read(path).expect("fixture")).expect("fixture schema");
    assert!(fixture.endpoint.starts_with("https://"));
    assert!(fixture.bucket.contains("-stg-"), "staging buckets only");
    assert!(fixture.prefix.ends_with('/'));
    assert!(fixture.credentials_file.is_some() != fixture.static_credentials_file.is_some());
    fixture
}

fn live_backend(fixture: &LiveFixture) -> S3Backend {
    let (access_key, secret_key) = match &fixture.static_credentials_file {
        Some(path) => {
            let keys: StaticCredentials =
                serde_json::from_slice(&fs::read(path).expect("static credentials"))
                    .expect("static credentials schema");
            (keys.access_key_id, keys.secret_access_key)
        }
        None => (String::new(), String::new()),
    };
    let config = S3Config::generic(&fixture.endpoint, &fixture.bucket, &access_key, &secret_key)
        .with_region(&fixture.region)
        .with_prefix(&fixture.prefix);
    match &fixture.credentials_file {
        Some(path) => S3Backend::new(config).with_credentials_file(path),
        None => S3Backend::new(config),
    }
}

fn run_key(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("cas-live-{}-{nanos}/{name}", std::process::id())
}

fn write_payload(dir: &Path, name: &str, body: &[u8]) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, body).expect("payload");
    path
}

fn read_remote(backend: &S3Backend, key: &str, dir: &Path) -> Vec<u8> {
    let path = dir.join("readback");
    assert!(
        backend.download(key, &path).expect("download"),
        "{key} exists"
    );
    fs::read(path).expect("readback")
}

fn delete_run(backend: &S3Backend, run_prefix: &str) {
    for key in backend.list(run_prefix).expect("list run objects") {
        backend.delete(&key).expect("delete run object");
    }
    assert!(backend
        .list(run_prefix)
        .expect("list after cleanup")
        .is_empty());
}

#[test]
#[ignore = "requires REDDB_S3_CAS_FIXTURE with staging S3 credentials"]
fn conditional_put_and_delete_follow_the_cas_contract() {
    let fixture = fixture();
    let backend = live_backend(&fixture);
    let dir = tempfile::tempdir().expect("local directory");
    let key = run_key("object");
    let run_prefix = key.split('/').next().expect("run prefix").to_string() + "/";

    let first = write_payload(dir.path(), "first", b"first");
    let v1 = backend
        .upload_conditional(&first, &key, ConditionalPut::IfAbsent)
        .expect("create-only PUT on an absent key");
    assert_eq!(
        backend.object_version(&key).expect("HEAD"),
        Some(v1.clone())
    );
    let second = write_payload(dir.path(), "second", b"second");
    assert!(matches!(
        backend.upload_conditional(&second, &key, ConditionalPut::IfAbsent),
        Err(BackendError::PreconditionFailed(_))
    ));
    assert_eq!(read_remote(&backend, &key, dir.path()), b"first");

    let v2 = backend
        .upload_conditional(&second, &key, ConditionalPut::IfVersion(v1.clone()))
        .expect("CAS with the current version");
    assert_ne!(v1, v2);
    assert_eq!(
        backend.object_version(&key).expect("HEAD"),
        Some(v2.clone())
    );
    let stale = write_payload(dir.path(), "stale", b"stale");
    assert!(matches!(
        backend.upload_conditional(&stale, &key, ConditionalPut::IfVersion(v1.clone())),
        Err(BackendError::PreconditionFailed(_))
    ));
    assert_eq!(read_remote(&backend, &key, dir.path()), b"second");

    assert!(matches!(
        backend.delete_conditional(&key, ConditionalDelete::IfVersion(v1)),
        Err(BackendError::PreconditionFailed(_))
    ));
    assert!(
        backend.exists(&key).expect("HEAD"),
        "a stale conditional DELETE must not remove the object"
    );
    backend
        .delete_conditional(&key, ConditionalDelete::IfVersion(v2))
        .expect("conditional DELETE with the current version");
    assert!(!backend.exists(&key).expect("HEAD"));
    delete_run(&backend, &run_prefix);
}

#[test]
#[ignore = "requires REDDB_S3_CAS_FIXTURE with staging S3 credentials"]
fn concurrent_conditional_puts_have_exactly_one_winner() {
    let fixture = Arc::new(fixture());
    let backend = live_backend(&fixture);
    let dir = tempfile::tempdir().expect("local directory");
    let base_key = run_key("race");
    let run_prefix = base_key.split('/').next().expect("run prefix").to_string() + "/";

    for round in 0..ROUNDS {
        let key = format!("{base_key}-{round}");
        let base = write_payload(dir.path(), "base", b"base");
        let base_version = backend
            .upload_conditional(&base, &key, ConditionalPut::IfAbsent)
            .expect("base object");
        let create_key = format!("{key}-create");
        for (target, condition) in [
            (key.clone(), ConditionalPut::IfVersion(base_version)),
            (create_key, ConditionalPut::IfAbsent),
        ] {
            let barrier = Arc::new(Barrier::new(CONTENDERS));
            let handles: Vec<_> = (0..CONTENDERS)
                .map(|contender| {
                    let fixture = fixture.clone();
                    let barrier = barrier.clone();
                    let target = target.clone();
                    let condition = condition.clone();
                    let payload = write_payload(
                        dir.path(),
                        &format!("contender-{contender}"),
                        format!("contender-{contender}-round-{round}").as_bytes(),
                    );
                    std::thread::spawn(move || {
                        let backend = live_backend(&fixture);
                        barrier.wait();
                        backend.upload_conditional(&payload, &target, condition)
                    })
                })
                .collect();
            let outcomes: Vec<_> = handles
                .into_iter()
                .map(|handle| handle.join().expect("contender thread"))
                .collect();
            let winners: Vec<_> = outcomes
                .iter()
                .enumerate()
                .filter_map(|(contender, outcome)| outcome.as_ref().ok().map(|v| (contender, v)))
                .collect();
            assert_eq!(winners.len(), 1, "round {round} {target}: {outcomes:?}");
            assert!(outcomes.iter().all(|outcome| matches!(
                outcome,
                Ok(_) | Err(BackendError::PreconditionFailed(_))
            )));
            let (winner, version) = winners[0];
            assert_eq!(
                read_remote(&backend, &target, dir.path()),
                format!("contender-{winner}-round-{round}").as_bytes()
            );
            assert_eq!(
                backend.object_version(&target).expect("HEAD").as_ref(),
                Some(version)
            );
        }
    }
    delete_run(&backend, &run_prefix);
}

#[test]
#[ignore = "requires REDDB_S3_CAS_FIXTURE with staging S3 credentials"]
fn lease_store_elects_one_writer_and_fences_a_stale_release() {
    let fixture = Arc::new(fixture());
    let backend = live_backend(&fixture);
    let run_prefix = run_key("leases").replace("/leases", "/");
    let database = "cas-live-database";

    let barrier = Arc::new(Barrier::new(CONTENDERS));
    let handles: Vec<_> = (0..CONTENDERS)
        .map(|contender| {
            let fixture = fixture.clone();
            let barrier = barrier.clone();
            let run_prefix = run_prefix.clone();
            std::thread::spawn(move || {
                let store =
                    LeaseStore::new(Arc::new(live_backend(&fixture))).with_prefix(run_prefix);
                barrier.wait();
                store.try_acquire(database, &format!("holder-{contender}"), ELECTED_TTL_MS)
            })
        })
        .collect();
    let outcomes: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().expect("contender thread"))
        .collect();
    let winners: Vec<_> = outcomes.iter().filter_map(|o| o.as_ref().ok()).collect();
    assert_eq!(winners.len(), 1, "{outcomes:?}");
    let lease = winners[0].clone();

    let store = LeaseStore::new(Arc::new(live_backend(&fixture))).with_prefix(run_prefix.clone());
    std::thread::sleep(Duration::from_millis(ELECTED_TTL_MS + 500));
    let successor = store
        .try_acquire(database, "successor", 60_000)
        .expect("successor takes the expired lease");
    assert!(matches!(
        store.release(&lease),
        Err(LeaseError::Stale { .. })
    ));
    assert_eq!(
        store
            .current(database)
            .expect("lease survives stale release"),
        Some(successor.clone())
    );
    store.release(&successor).expect("current holder release");
    assert!(store.current(database).expect("lease read").is_none());
    delete_run(&backend, &run_prefix);
}
