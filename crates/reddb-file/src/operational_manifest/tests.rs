use std::fs;

use super::*;

fn temp_manifest() -> (tempfile::TempDir, OperationalManifest) {
    let dir = tempfile::tempdir().unwrap();
    let manifest = OperationalManifest::for_db_path(&dir.path().join("data.rdb"));
    (dir, manifest)
}

fn write_collection(manifest: &OperationalManifest, name: &str, bytes: &[u8]) {
    fs::write(manifest.collection_path_for_test(name), bytes).unwrap();
}

fn read_collection(manifest: &OperationalManifest, name: &str) -> Vec<u8> {
    fs::read(manifest.collection_path_for_test(name)).unwrap()
}

fn parent_with_users(bytes: &[u8]) -> (tempfile::TempDir, OperationalManifest) {
    let (dir, parent) = temp_manifest();
    parent.recover_or_bootstrap(&["users".to_string()]).unwrap();
    write_collection(&parent, "users", bytes);
    (dir, parent)
}

#[test]
fn manifest_round_trip_validates_checksum() {
    let mut manifest = empty_manifest();
    manifest.generation = 7;
    manifest.collections.insert(
        "users".to_string(),
        CollectionEntry {
            state: CollectionState::Active,
            path: "users.rcol".to_string(),
            source: None,
        },
    );
    let decoded = manifest_from_bytes(&manifest_to_bytes(&manifest).unwrap()).unwrap();
    assert_eq!(decoded.generation, 7);
    assert_eq!(decoded.collections["users"].path, "users.rcol");
}

#[test]
fn streamed_manifest_preserves_the_previous_encoding_and_write_errors() {
    let mut manifest = empty_manifest();
    manifest.generation = 7;
    manifest.collections.insert(
        "tenant/á\"".to_string(),
        CollectionEntry {
            state: CollectionState::Active,
            path: "a\\b.rcol".to_string(),
            source: None,
        },
    );
    let mut body = manifest_body_json(&manifest);
    let checksum = crc32fast::hash(&serde_json::to_vec(&Value::Object(body.clone())).unwrap());
    body.insert("checksum".into(), Value::String(format!("{checksum:08x}")));
    let previous = serde_json::to_vec_pretty(&Value::Object(body)).unwrap();
    assert_eq!(manifest_to_bytes(&manifest).unwrap(), previous);
    assert_eq!(manifest_from_bytes(&previous).unwrap().generation, 7);

    struct FailedWriter;
    impl io::Write for FailedWriter {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::PermissionDenied.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    assert_eq!(
        write_manifest(FailedWriter, &manifest).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[test]
fn checksum_rejects_corruption() {
    let mut manifest = empty_manifest();
    manifest.generation = 1;
    let text = String::from_utf8(manifest_to_bytes(&manifest).unwrap())
        .unwrap()
        .replace("\"generation\": 1", "\"generation\": 9");
    assert!(manifest_from_bytes(text.as_bytes())
        .unwrap_err()
        .to_string()
        .contains("checksum mismatch"));
}

#[test]
fn recover_removes_pending_drop_and_quarantines_orphans() {
    let (_dir, manifest) = temp_manifest();
    manifest
        .recover_or_bootstrap(&["live".to_string(), "gone".to_string()])
        .unwrap();
    write_collection(&manifest, "orphan", b"orphan");
    let _drop = manifest.prepare_collection_drop("gone").unwrap();

    assert_eq!(
        manifest.recover_or_bootstrap(&[]).unwrap(),
        vec!["gone".to_string()]
    );
    assert!(manifest.collection_path_for_test("live").exists());
    assert!(!manifest.collection_path_for_test("gone").exists());
    assert!(!manifest.collection_path_for_test("orphan").exists());
    assert!(manifest.quarantine_path_for_test("orphan.rcol").exists());
}

#[test]
fn create_and_drop_collection_are_idempotent_and_escape_names() {
    let (_dir, manifest) = temp_manifest();
    manifest.create_collection("tenant/a b").unwrap();
    let first_generation = manifest.read_generation_for_test().unwrap();
    manifest.create_collection("tenant/a b").unwrap();
    assert_eq!(
        manifest.read_generation_for_test().unwrap(),
        first_generation
    );
    let col_path = manifest.collection_path_for_test("tenant/a b");
    assert!(col_path.exists());
    assert!(col_path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .contains("%2F"));

    let _drop = manifest.prepare_collection_drop("missing").unwrap();
    assert_eq!(
        manifest.read_generation_for_test().unwrap(),
        first_generation
    );
    manifest
        .prepare_collection_drop("tenant/a b")
        .unwrap()
        .finish()
        .unwrap();
    assert!(!col_path.exists());
    assert!(manifest.read_generation_for_test().unwrap() > first_generation);
}

#[test]
fn collection_rename_keeps_files_and_is_idempotent() {
    let (_dir, manifest) = temp_manifest();
    manifest.create_collection("red_queue_meta").unwrap();
    let old_path = manifest.collection_path_for_test("red_queue_meta");
    fs::write(&old_path, b"preserved").unwrap();
    let generation = manifest.read_generation_for_test().unwrap();

    manifest
        .rename_collections(&[("red_queue_meta", "red.queue.meta")])
        .unwrap();
    let published = manifest.load_current().unwrap().unwrap();
    assert!(!published.collections.contains_key("red_queue_meta"));
    assert_eq!(
        published.collections["red.queue.meta"].path,
        "red_queue_meta.rcol"
    );
    assert_eq!(fs::read(&old_path).unwrap(), b"preserved");
    assert_eq!(published.generation, generation + 1);
    assert_eq!(
        manifest
            .create_collection("red_queue_meta")
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    manifest
        .recover_or_bootstrap(&["red.queue.meta".into()])
        .unwrap();
    manifest
        .rename_collections(&[("red_queue_meta", "red.queue.meta")])
        .unwrap();
    assert_eq!(manifest.read_generation_for_test().unwrap(), generation + 1);
    assert_eq!(fs::read(&old_path).unwrap(), b"preserved");
}

#[test]
fn collision_reconciliation_rejects_append_only_rows_owned_by_loser() {
    let (_dir, manifest) = temp_manifest();
    manifest.create_collection("red_config").unwrap();
    manifest.create_collection("red.config").unwrap();
    let mut current = manifest.load_current().unwrap().unwrap();
    current.append_only_retired.insert(
        "red.config".to_string(),
        AppendOnlyRetiredState {
            row_count: 7,
            segment_high_water: 3,
        },
    );
    current.generation += 1;
    manifest.publish(&current).unwrap();
    let generation = current.generation;

    let error = manifest
        .reconcile_collection_collisions(&[("red_config", "red.config", "red.config")])
        .expect_err("append-only data cannot be discarded as an empty duplicate");
    assert!(error.to_string().contains("still owns 7 append-only rows"));
    let unchanged = manifest.load_current().unwrap().unwrap();
    assert_eq!(unchanged.generation, generation);
    assert!(unchanged.collections.contains_key("red_config"));
    assert!(unchanged.collections.contains_key("red.config"));
}

#[test]
fn collection_rename_collision_rejects_the_whole_batch() {
    let (_dir, manifest) = temp_manifest();
    for name in ["red_config", "red_queue_meta", "red.queue.meta"] {
        manifest.create_collection(name).unwrap();
    }
    let before = fs::read(manifest.root.join(MANIFEST_FILE)).unwrap();
    assert!(manifest
        .rename_collections(&[
            ("red_config", "red.config"),
            ("red_queue_meta", "red.queue.meta"),
        ])
        .is_err());
    assert_eq!(fs::read(manifest.root.join(MANIFEST_FILE)).unwrap(), before);
    let state = manifest.load_current().unwrap().unwrap();
    assert!(state.collections.contains_key("red_config"));
    assert!(!state.collections.contains_key("red.config"));
}

#[test]
fn collection_rename_preserves_a_live_shared_fork() {
    let (_dir, manifest) = temp_manifest();
    manifest.create_collection("red_config").unwrap();
    manifest.create_fork("shared", 1).unwrap();
    manifest
        .rename_collections(&[("red_config", "red.config")])
        .unwrap();
    let parent = manifest.load_current().unwrap().unwrap();
    assert!(parent.collections.contains_key("red.config"));
    assert!(!parent.collections.contains_key("red_config"));

    let fork = manifest.fork_handle("shared");
    let source = fork.load_current().unwrap().unwrap().collections["red_config"]
        .source
        .clone();
    fork.rename_collections(&[("red_config", "red.config")])
        .unwrap();
    let after = fork.load_current().unwrap().unwrap();
    assert_eq!(after.collections["red.config"].source, source);
    assert!(after.fork_origin.is_some());
}

#[test]
fn renamed_collection_keeps_fork_isolation_and_drop_uses_recorded_path() {
    let (_dir, manifest) = temp_manifest();
    manifest.create_collection("red_config").unwrap();
    let old_path = manifest.collection_path_for_test("red_config");
    fs::write(&old_path, b"before fork").unwrap();
    manifest
        .rename_collections(&[("red_config", "red.config")])
        .unwrap();
    manifest.create_fork("child", 1).unwrap();
    manifest
        .materialize_forks_before_write("red.config")
        .unwrap();
    fs::write(&old_path, b"after fork").unwrap();

    let fork = manifest.fork_handle("child");
    let child = fork.load_current().unwrap().unwrap();
    let entry = &child.collections["red.config"];
    assert!(entry.source.is_none());
    assert_eq!(
        fs::read(fork.collections_dir().join(&entry.path)).unwrap(),
        b"before fork"
    );
    manifest
        .prepare_collection_drop("red.config")
        .unwrap()
        .finish()
        .unwrap();
    assert!(!old_path.exists());
    assert_eq!(
        fs::read(fork.collections_dir().join(&entry.path)).unwrap(),
        b"before fork"
    );
}

#[test]
fn next_manifest_helper_writes_next_file_without_publishing() {
    let (_dir, manifest) = temp_manifest();
    manifest.recover_or_bootstrap(&[]).unwrap();
    manifest.write_next_manifest_for_test("future").unwrap();
    assert!(manifest.root.join(NEXT_MANIFEST_FILE).exists());
    assert!(manifest
        .load_current()
        .unwrap()
        .unwrap()
        .collections
        .is_empty());
}

#[test]
fn manifest_parser_rejects_malformed_shapes() {
    assert!(manifest_from_bytes(b"[]").is_err());
    assert!(manifest_from_bytes(br#"{"format_version":1}"#).is_err());
    assert!(CollectionState::parse("bad").is_err());
    for bad in [
        serde_json::json!({ "format_version": 2, "generation": 0, "collections": {} }),
        serde_json::json!({ "format_version": FORMAT_VERSION, "collections": {} }),
        serde_json::json!({ "format_version": FORMAT_VERSION, "generation": 0 }),
        serde_json::json!({ "format_version": FORMAT_VERSION, "generation": 0, "collections": { "users": "bad" } }),
        serde_json::json!({ "format_version": FORMAT_VERSION, "generation": 0, "collections": { "users": { "path": "users.rcol" } } }),
        serde_json::json!({ "format_version": FORMAT_VERSION, "generation": 0, "collections": { "users": { "state": "active" } } }),
    ] {
        assert!(manifest_from_object(bad.as_object().unwrap()).is_err());
    }
}

#[test]
fn unique_quarantine_path_adds_suffix_when_needed() {
    let (_dir, manifest) = temp_manifest();
    manifest.ensure_dirs().unwrap();
    fs::write(manifest.quarantine_dir().join("orphan.rcol"), b"one").unwrap();
    fs::write(manifest.quarantine_dir().join("orphan.rcol.1"), b"two").unwrap();
    assert_eq!(
        manifest.unique_quarantine_path("orphan.rcol"),
        manifest.quarantine_dir().join("orphan.rcol.2")
    );
}

#[test]
fn fork_create_is_metadata_only_and_copies_no_data() {
    let (_dir, parent) = parent_with_users(b"parent-rows");
    parent.create_fork("exp", 42).unwrap();
    let fork = parent.fork_handle("exp");

    assert!(!fork.collection_path_for_test("users").exists());
    let forks = parent.list_forks().unwrap();
    assert_eq!(forks.len(), 1);
    assert_eq!(forks[0].name, "exp");
    assert_eq!(forks[0].fork_lsn, 42);
    assert_eq!(forks[0].parent_store, parent.store_identity());
    assert_eq!(fork.fork_origin().unwrap().unwrap().fork_lsn, 42);
    assert!(parent.fork_origin().unwrap().is_none());
}

#[test]
fn fork_writes_are_invisible_to_parent() {
    let (_dir, parent) = parent_with_users(b"v0");
    parent.create_fork("exp", 1).unwrap();
    let fork = parent.fork_handle("exp");

    fork.hydrate_collection("users").unwrap();
    write_collection(&fork, "users", b"fork-only");
    assert_eq!(read_collection(&fork, "users"), b"fork-only");
    assert_eq!(read_collection(&parent, "users"), b"v0");
    assert!(fork.fork_origin().unwrap().is_some());
}

#[test]
fn fork_recovery_quarantines_partial_hydration_artifact() {
    let (_dir, parent) = parent_with_users(b"complete-parent-copy");
    parent.create_fork("exp", 1).unwrap();
    let fork = parent.fork_handle("exp");
    write_collection(&fork, "users", b"partial");

    fork.recover_or_bootstrap(&[]).unwrap();
    assert!(
        !fork.collection_path_for_test("users").exists(),
        "shared-by-reference fork recovery must not keep half-hydrated local artifacts"
    );
    assert_eq!(read_collection(&parent, "users"), b"complete-parent-copy");
    let forks = parent.list_forks().unwrap();
    assert_eq!(forks.len(), 1);
    assert_eq!(
        forks[0].hydration_state,
        ForkHydrationState::SharedByReference
    );
}

#[test]
fn recovery_rejects_manifest_referencing_missing_artifact() {
    let (_dir, parent) = temp_manifest();
    parent.recover_or_bootstrap(&["users".to_string()]).unwrap();
    fs::remove_file(parent.collection_path_for_test("users")).unwrap();
    assert!(parent
        .recover_or_bootstrap(&[])
        .unwrap_err()
        .to_string()
        .contains("missing collection artifact"));
}

#[test]
fn parent_writes_after_fork_are_invisible_to_fork() {
    let (_dir, parent) = parent_with_users(b"as-of-fork");
    parent.create_fork("exp", 5).unwrap();
    let fork = parent.fork_handle("exp");

    parent.materialize_forks_before_write("users").unwrap();
    write_collection(&parent, "users", b"parent-moved-on");
    assert_eq!(read_collection(&fork, "users"), b"as-of-fork");
    assert_eq!(read_collection(&parent, "users"), b"parent-moved-on");
}

#[test]
fn drop_fork_removes_private_files_and_leaves_parent_intact() {
    let (_dir, parent) = parent_with_users(b"keep-me");
    parent.create_fork("exp", 9).unwrap();
    let fork = parent.fork_handle("exp");
    fork.hydrate_collection("users").unwrap();
    write_collection(&fork, "users", b"fork-private");
    let fork_root = fork.root.clone();

    assert!(parent.drop_fork("exp").unwrap());
    assert!(!fork_root.exists());
    assert_eq!(read_collection(&parent, "users"), b"keep-me");
    assert!(parent.list_forks().unwrap().is_empty());
    assert!(!parent.drop_fork("exp").unwrap());
}

#[test]
fn parent_recovery_retains_dropped_collection_file_referenced_by_live_fork() {
    let (_dir, parent) = parent_with_users(b"as-of-fork");
    parent.create_fork("exp", 12).unwrap();
    let _drop = parent.prepare_collection_drop("users").unwrap();

    assert_eq!(
        parent.recover_or_bootstrap(&[]).unwrap(),
        vec!["users".to_string()]
    );
    assert!(
        parent.collection_path_for_test("users").exists(),
        "live fork source must keep the parent artifact available"
    );
    let fork = parent.fork_handle("exp");
    fork.hydrate_collection("users").unwrap();
    assert_eq!(read_collection(&fork, "users"), b"as-of-fork");
}

#[test]
fn dropping_last_referencing_fork_releases_parent_file_to_retention() {
    let (_dir, parent) = parent_with_users(b"as-of-fork");
    parent.create_fork("exp", 12).unwrap();
    let _drop = parent.prepare_collection_drop("users").unwrap();
    parent.recover_or_bootstrap(&[]).unwrap();

    assert!(parent.drop_fork("exp").unwrap());
    assert!(!parent.collection_path_for_test("users").exists());
    assert!(parent.quarantine_path_for_test("users.rcol").exists());
}

#[test]
fn detach_fork_hydrates_and_survives_parent_removal() {
    let (_dir, parent) = parent_with_users(b"successful-experiment");
    parent.create_fork("exp", 21).unwrap();
    let detached = parent.detach_fork("exp").unwrap().unwrap();

    assert!(parent.list_forks().unwrap().is_empty());
    assert!(detached.fork_origin().unwrap().is_none());
    assert_eq!(
        read_collection(&detached, "users"),
        b"successful-experiment"
    );

    fs::remove_dir_all(&parent.root).unwrap();
    assert_eq!(
        detached.recover_or_bootstrap(&[]).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        read_collection(&detached, "users"),
        b"successful-experiment"
    );
}

#[test]
fn promote_fork_replaces_primary_and_archives_parent() {
    let (_dir, parent) = parent_with_users(b"old-primary");
    parent.create_fork("exp", 21).unwrap();
    let fork = parent.fork_handle("exp");
    fork.hydrate_collection("users").unwrap();
    write_collection(&fork, "users", b"new-primary");

    let outcome = parent.promote_fork("exp").unwrap().unwrap();
    assert_eq!(outcome.name, "exp");
    assert_eq!(outcome.fork_lsn, 21);
    assert_eq!(read_collection(&parent, "users"), b"new-primary");
    assert!(parent.fork_origin().unwrap().is_none());
    assert!(parent.list_forks().unwrap().is_empty());
    assert_eq!(
        read_collection(&outcome.archived_parent, "users"),
        b"old-primary"
    );
}

#[test]
fn promotion_recovery_resumes_after_fork_moves_to_staging() {
    let (_dir, parent) = parent_with_users(b"old-primary");
    parent.create_fork("exp", 21).unwrap();
    let fork = parent.fork_handle("exp");
    fork.hydrate_collection("users").unwrap();
    write_collection(&fork, "users", b"new-primary");
    fs::rename(&fork.root, &parent.promoting_fork_handle("exp").root).unwrap();

    parent.recover_or_bootstrap(&[]).unwrap();
    assert_eq!(read_collection(&parent, "users"), b"new-primary");
    assert!(parent.fork_origin().unwrap().is_none());
    assert!(parent.list_forks().unwrap().is_empty());
    assert_eq!(
        read_collection(&parent.archived_parent_handle("exp"), "users"),
        b"old-primary"
    );
}

#[test]
fn detach_fork_resumes_after_move_before_origin_clear() {
    let (_dir, parent) = parent_with_users(b"as-of-fork");
    parent.create_fork("exp", 34).unwrap();
    let fork = parent.fork_handle("exp");
    fork.hydrate_shared_collections().unwrap();
    let detached = parent.detached_fork_handle("exp");
    fs::rename(&fork.root, &detached.root).unwrap();

    let resumed = parent.detach_fork("exp").unwrap().unwrap();
    assert_eq!(resumed.root, detached.root);
    assert!(parent.list_forks().unwrap().is_empty());
    assert!(resumed.fork_origin().unwrap().is_none());
    assert_eq!(read_collection(&resumed, "users"), b"as-of-fork");
}

#[test]
fn detach_fork_releases_parent_retention_pin() {
    let (_dir, parent) = parent_with_users(b"as-of-fork");
    parent.create_fork("exp", 55).unwrap();
    let _drop = parent.prepare_collection_drop("users").unwrap();
    parent.recover_or_bootstrap(&[]).unwrap();
    assert!(parent.collection_path_for_test("users").exists());

    let detached = parent.detach_fork("exp").unwrap().unwrap();
    parent.recover_or_bootstrap(&[]).unwrap();
    assert!(!parent.collection_path_for_test("users").exists());
    assert_eq!(read_collection(&detached, "users"), b"as-of-fork");
}

#[test]
fn fork_creation_rejects_duplicate_and_missing_parent() {
    let (_dir, parent) = temp_manifest();
    assert_eq!(
        parent.create_fork("exp", 0).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    parent.recover_or_bootstrap(&[]).unwrap();
    parent.create_fork("exp", 0).unwrap();
    assert_eq!(
        parent.create_fork("exp", 0).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
}
