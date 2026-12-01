#![cfg(feature = "backend-s3")]

//! Live check of the serverless archive's object-store contract on Cloudflare
//! R2 (or any S3-compatible endpoint): conditional PUTs, version tokens,
//! generation-head fencing, and a full generation + WAL restore.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use reddb_server::replication::lease::WriterLease;
use reddb_server::runtime::serverless_snapshot_publication::{
    GenerationPointer, SnapshotPublicationError, SnapshotPublicationStore,
};
use reddb_server::runtime::serverless_wal_archive::restore_generation;
use reddb_server::storage::backend::{
    AtomicRemoteBackend, BackendError, ConditionalPut, RemoteBackend, S3Backend, S3Config,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveFixture {
    endpoint: String,
    bucket: String,
    prefix: String,
    credentials_file: PathBuf,
}

fn lease(holder: &str, generation: u64) -> WriterLease {
    WriterLease {
        database_key: "live".into(),
        holder_id: holder.into(),
        term: 1,
        generation,
        acquired_at_ms: 1,
        expires_at_ms: u64::MAX,
    }
}

/// Writes only synthetic objects below a unique run prefix.
#[test]
#[ignore = "requires REDDB_SERVERLESS_R2_FIXTURE with scoped staging credentials"]
fn serverless_archive_contract_holds_on_live_object_storage() {
    let fixture_path = std::env::var("REDDB_SERVERLESS_R2_FIXTURE").expect("explicit fixture path");
    let fixture: LiveFixture =
        serde_json::from_slice(&fs::read(fixture_path).expect("fixture")).expect("fixture schema");
    assert!(fixture.endpoint.starts_with("https://"));
    assert!(fixture.prefix.starts_with("qualification/") && fixture.prefix.ends_with('/'));
    let run = format!(
        "{}serverless-archive-{}/",
        fixture.prefix,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let backend: Arc<S3Backend> = Arc::new(
        S3Backend::new(
            S3Config::generic(&fixture.endpoint, &fixture.bucket, "", "")
                .with_region("auto")
                .with_prefix(&run),
        )
        .with_credentials_file(&fixture.credentials_file),
    );
    let dir = tempfile::tempdir().unwrap();

    // Immutable objects: a second create is refused with 412.
    let body = dir.path().join("body");
    fs::write(&body, b"segment").unwrap();
    backend
        .upload_if_absent(&body, "immutable")
        .expect("first create");
    assert!(matches!(
        backend.upload_if_absent(&body, "immutable"),
        Err(BackendError::PreconditionFailed(_))
    ));
    // Version tokens: HEAD returns the ETag; a stale If-Match is refused.
    let version = backend
        .object_version("immutable")
        .expect("HEAD an existing object")
        .expect("object exists");
    fs::write(&body, b"segment-2").unwrap();
    backend
        .upload_conditional(
            &body,
            "immutable",
            ConditionalPut::IfVersion(version.clone()),
        )
        .expect("CAS with the current version");
    assert!(matches!(
        backend.upload_conditional(&body, "immutable", ConditionalPut::IfVersion(version)),
        Err(BackendError::PreconditionFailed(_))
    ));

    // Generation head fencing on the live backend.
    let database_key = "db/main.rdb".to_string();
    let wal = {
        let mut wal = reddb_file::encode_wal_file_header().to_vec();
        wal.extend_from_slice(b"gen");
        wal
    };
    let prefix = reddb_file::serverless_generation_prefix(&database_key, 1, 1, "live");
    let wal_name = reddb_file::unified_wal_path(std::path::Path::new("data.rdb"))
        .to_string_lossy()
        .to_string();
    let mut files = Vec::new();
    for (role, relative, bytes) in [
        (
            reddb_file::ServerlessGenerationFileRole::Data,
            "data.rdb",
            b"pages".to_vec(),
        ),
        (
            reddb_file::ServerlessGenerationFileRole::Wal,
            wal_name.as_str(),
            wal,
        ),
    ] {
        let path = dir.path().join(relative);
        fs::write(&path, &bytes).unwrap();
        let key = format!("{prefix}files/{relative}");
        backend.upload_if_absent(&path, &key).unwrap();
        files.push(reddb_file::ServerlessGenerationFile {
            role,
            relative_path: relative.into(),
            key,
            size: bytes.len() as u64,
            sha256: reddb_file::sha256_bytes_hex(&bytes),
        });
    }
    let manifest_key = reddb_file::serverless_generation_manifest_key(&prefix);
    let manifest_path = dir.path().join("manifest");
    fs::write(
        &manifest_path,
        reddb_file::encode_serverless_generation_manifest_json(
            &reddb_file::ServerlessGenerationManifest {
                database_key: database_key.clone(),
                epoch: 1,
                sequence: 1,
                wal_lsn: 0,
                wal_prev_sha256: None,
                created_at_ms: 1,
                files,
            },
        )
        .unwrap(),
    )
    .unwrap();
    backend
        .upload_if_absent(&manifest_path, &manifest_key)
        .unwrap();
    let pointer = GenerationPointer {
        manifest_key,
        data_key: format!("{prefix}files/data.rdb"),
        wal_lsn: 0,
    };
    let atomic: Arc<dyn AtomicRemoteBackend> = backend.clone();
    let writer = SnapshotPublicationStore::new(Arc::clone(&atomic), database_key.clone());
    writer.observe_for_boot().unwrap();
    let epoch = writer
        .claim_generation_stream(&lease("a", 1), 1, Some(&pointer))
        .expect("first claim");

    // One archived segment, then a successor takes over.
    let mut payload = Vec::new();
    reddb_file::push_serverless_wal_segment_frame(&mut payload, b"f1");
    let (segment, _) = reddb_file::encode_serverless_wal_segment(
        &reddb_file::ServerlessWalSegmentHeader {
            wal_format_version: reddb_file::encode_wal_file_header()[4],
            epoch,
            first_lsn: 1,
            last_lsn: 1,
            prev_sha256: None,
        },
        1,
        &payload,
    )
    .unwrap();
    let segment_path = dir.path().join("segment");
    fs::write(&segment_path, segment).unwrap();
    backend
        .upload_if_absent(
            &segment_path,
            &reddb_file::serverless_wal_segment_key(&database_key, epoch, 1, 1),
        )
        .unwrap();
    let successor = SnapshotPublicationStore::new(Arc::clone(&atomic), database_key.clone());
    successor.observe_for_boot().unwrap();
    successor
        .claim_generation_stream(&lease("b", 2), 2, None)
        .expect("successor claim");
    assert!(matches!(
        writer.publish_generation(&lease("a", 1), &pointer),
        Err(SnapshotPublicationError::Fenced(_))
    ));
    let head = successor.observed_head().unwrap();
    let restored = restore_generation(backend.as_ref(), &head, &dir.path().join("restore"))
        .expect("restore from live storage");
    assert_eq!(restored.last_lsn, 1);
    let bytes = fs::read(dir.path().join("restore").join(&wal_name)).unwrap();
    assert!(bytes.ends_with(b"genf1"));

    for key in backend.list("").unwrap() {
        let _ = backend.delete(&key);
    }
}
