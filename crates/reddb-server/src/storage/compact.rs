//! Offline native rewrite. Source is read-locked against writers and never
//! opened by a recovering writer. A new directory owns all output; the main
//! filename is published only after sync and a complete record-by-record
//! readback.
use crate::storage::engine::{Page, PageType, Pager, PagerConfig, HEADER_SIZE, PAGE_SIZE};
use reddb_engine::storage::{
    btree::BTree,
    pager_io::{DWB_ZONE_PAGES, DWB_ZONE_START_PAGE, FIRST_ALLOCATABLE_PAGE},
};
use reddb_file as f;
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
mod assets;
pub(crate) mod boot_system_wal;
mod catalog;
pub(crate) mod catalog_aliases;
mod internal_metadata;
#[cfg(test)]
pub(crate) mod legacy_fixture;
mod salvage;
mod scrub;
mod source;
use catalog::Catalog;
pub use salvage::{
    salvage_paged_collections, salvage_paged_indexes, PagedCollectionLoss,
    PagedCollectionSalvageReport, PagedIndexSalvageFinding, PagedIndexSalvageReport,
};
pub use scrub::{
    scrub_paged, scrub_paged_trees, PagedScrubReport, PagedTreeFinding, PagedTreeScrubReport,
};
use source::Source;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug)]
pub struct CompactionReport {
    pub source_bytes: u64,
    pub destination_bytes: u64,
    pub source_allocated_bytes: Option<u64>,
    pub destination_allocated_bytes: Option<u64>,
    /// Includes exact persisted key and secondary-index records.
    pub records: u64,
    pub trees: usize,
    /// Historical stale backlinks reconstructed from validated forward/owner order.
    pub repaired_leaf_backlinks: u64,
    /// Only operator-selected canonical recovery can retire boot-derived WAL actions.
    pub retired_boot_system_wal_actions: usize,
    pub reconciled_system_collections: usize,
    pub imported_system_records: usize,
}

impl CompactionReport {
    pub fn machine_json(&self) -> String {
        format!(
            r#"{{"source_bytes":{},"destination_bytes":{},"records":{},"trees":{},"repaired_leaf_backlinks":{},"retired_boot_system_wal_actions":{},"reconciled_system_collections":{},"imported_system_records":{},"source_allocated_bytes":{},"destination_allocated_bytes":{}}}"#,
            self.source_bytes,
            self.destination_bytes,
            self.records,
            self.trees,
            self.repaired_leaf_backlinks,
            self.retired_boot_system_wal_actions,
            self.reconciled_system_collections,
            self.imported_system_records,
            self.source_allocated_bytes
                .map_or_else(|| "null".into(), |n| n.to_string()),
            self.destination_allocated_bytes
                .map_or_else(|| "null".into(), |n| n.to_string())
        )
    }
}

/// Rewrite a closed, checkpointed paged file into an exclusively-created output
/// directory. On failure the source is unchanged and the incomplete output is
/// retained for diagnosis. This does not switch a serving database or vacuum MVCC.
pub fn compact_paged(source: &Path, destination: &Path) -> Result<CompactionReport> {
    compact_paged_inner(source, destination, None, None, false)
}

/// Rewrite a closed store while explicitly retiring the obsolete physical
/// `red_config` identity. A populated legacy tree is promoted when the
/// canonical tree is empty. When both trees are populated, `red.config` is
/// retained in full and the legacy tree is retired. The source remains
/// unchanged and ordinary compaction never enables this.
pub fn compact_paged_canonical_system_config(
    source: &Path,
    destination: &Path,
) -> Result<CompactionReport> {
    compact_paged_inner(source, destination, None, None, true)
}

/// Replay a supported pending unified WAL only against an isolated copy, then
/// publish a validated compacted database. The locked source is never opened
/// by a writer. Unsupported WAL families and ambiguous recovery fail closed.
pub fn recover_paged_wal(source: &Path, destination: &Path) -> Result<CompactionReport> {
    recover_paged_wal_inner(source, destination, false)
}

/// Recover an isolated copy while explicitly retaining `red.config`.
/// WAL actions targeting the divergent `red_config` are refused, except for
/// proven process metadata recreated at boot. Those actions are retired without
/// retargeting their entity IDs; every other committed action is replayed.
pub fn recover_paged_wal_canonical_system_config(
    source: &Path,
    destination: &Path,
) -> Result<CompactionReport> {
    recover_paged_wal_inner(source, destination, true)
}

fn recover_paged_wal_inner(
    source: &Path,
    destination: &Path,
    retain_canonical_system_config: bool,
) -> Result<CompactionReport> {
    use crate::storage::wal::{WalReader, WalRecord};
    let source = source.canonicalize()?;
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    for owned in [
        f::support_dir_for(&source),
        source.with_file_name(format!("{}.ops", f::data_file_name(&source))),
    ] {
        if owned.exists() {
            ensure(
                !parent.starts_with(owned.canonicalize()?),
                "destination is inside source storage",
            )?;
        }
    }
    let guard = Arc::new(Source::open_for_wal_recovery(&source)?);
    guard.verify_superblocks()?;
    salvage::verify_wal_recovery_sidecars(&source)?;
    let wal = f::unified_wal_path(&source);
    let engine_wal = f::engine_wal_path(&source);
    let pending_unified = wal_has_records(&wal)?;
    let pending_engine = wal_has_records(&engine_wal)?;
    ensure(
        pending_unified
            || pending_engine
            || guard.pending_double_write
            || guard.header.checkpoint_in_progress,
        "no pending recovery",
    )?;
    ensure(
        !guard.header.checkpoint_in_progress || pending_engine,
        "interrupted page checkpoint requires its engine WAL",
    )?;
    let mut boot_wal =
        if retain_canonical_system_config && pending_unified && !guard.pending_double_write {
            boot_system_wal::BootSystemWalPlan::prepare(&guard, &wal, pending_engine)?
        } else {
            boot_system_wal::BootSystemWalPlan::default()
        };
    let pending_ownership = if pending_unified {
        verify_wal_recovery_records(
            &wal,
            retain_canonical_system_config && !guard.pending_double_write,
            &boot_wal,
        )?
    } else {
        false
    };
    if !guard.pending_double_write
        && !guard.header.checkpoint_in_progress
        && !pending_ownership
        && !pending_engine
    {
        salvage::verify_vault(&source, &guard)?;
    }
    let mut recovered_engine_xid = 0;
    if pending_engine {
        for entry in WalReader::open(&engine_wal)?.iter() {
            match entry?.1 {
                WalRecord::Begin { .. }
                | WalRecord::Commit { .. }
                | WalRecord::Rollback { .. }
                | WalRecord::Checkpoint { .. } => {}
                WalRecord::PageWrite { page_id, data, .. } => {
                    ensure(
                        page_id > 0
                            && !(DWB_ZONE_START_PAGE..FIRST_ALLOCATABLE_PAGE).contains(&page_id)
                            && u64::from(page_id) < guard.bytes.div_ceil(PAGE_SIZE as u64)
                            && data.len() == PAGE_SIZE,
                        "invalid engine WAL page",
                    )?;
                    let page = Page::from_slice(&data)?;
                    ensure(
                        page.page_id() == page_id,
                        "engine WAL page identity mismatch",
                    )?;
                    page.page_type()?;
                    // Engine transactions log page bytes before Pager::write_page
                    // updates the page checksum. The WAL frame itself protects
                    // the image; redo will seal the page before writing it.
                }
                _ => return Err("unsupported engine WAL record".into()),
            }
        }
    }
    std::fs::create_dir(destination)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o700))?;
    }
    let stage = destination.join(".wal-replay");
    std::fs::create_dir(&stage)?;
    let name = source.file_name().ok_or("source filename is missing")?;
    let staged_source = stage.join(name);
    guard.copy_snapshot(&staged_source)?;
    copy_sidecars(&source, &staged_source, true)?;
    copy_physical_metadata_files(&source, &staged_source)?;
    let preserved_audit = detach_recovery_audit_logs(&staged_source, &stage)?;
    let config = crate::storage::unified::UnifiedStoreConfig {
        resident_memory_bytes_max: guard
            .header
            .requires_disk_residency()
            .then_some(64 * 1024 * 1024),
        ..Default::default()
    };
    if pending_engine {
        let pager = Pager::open(
            &staged_source,
            PagerConfig {
                disk_residency: config.resident_memory_bytes_max.is_some(),
                ..PagerConfig::default()
            },
        )?;
        let wal = f::engine_wal_path(&staged_source);
        recovered_engine_xid = replay_engine_wal_on_copy(&pager, &wal)?;
        let mut writer = crate::storage::wal::WalWriter::open(&wal)?;
        writer.truncate()?;
        writer.sync()?;
    }
    if retain_canonical_system_config && pending_unified && guard.pending_double_write {
        // Restore the copy's DWB before trusting catalog roots or deletion IDs.
        // The preserved source and its pending frame remain untouched.
        {
            let pager = Pager::open(
                &staged_source,
                PagerConfig {
                    disk_residency: config.resident_memory_bytes_max.is_some(),
                    ..PagerConfig::default()
                },
            )?;
            pager.sync()?;
        }
        let checkpoint = Arc::new(Source::open_for_wal_recovery(&staged_source)?);
        let staged_wal = f::unified_wal_path(&staged_source);
        boot_wal =
            boot_system_wal::BootSystemWalPlan::prepare(&checkpoint, &staged_wal, pending_engine)?;
        verify_wal_recovery_records(&staged_wal, true, &boot_wal)?;
    }
    let catalog_plan = if retain_canonical_system_config {
        catalog_aliases::CanonicalCatalogPlan::prepare(
            &staged_source,
            &f::unified_wal_path(&staged_source),
        )?
    } else {
        catalog_aliases::CanonicalCatalogPlan::default()
    };
    let probabilistic_deltas;
    let mut has_vector_cache = false;
    {
        let store = crate::storage::unified::UnifiedStore::open_with_config_for_recovery(
            &staged_source,
            config,
            retain_canonical_system_config,
            Some(&boot_wal),
            Some(&catalog_plan),
        )?;
        boot_wal.preserve_identity_floors(&store)?;
        catalog_plan.restore(&store)?;
        if pending_engine || guard.pending_double_write {
            store.reconcile_physical_recovery()?;
        }
        if pending_unified || pending_engine || guard.pending_double_write {
            // Replayed physical pages or logical overlays may contain newer
            // identifiers than the old catalog. Capture their floors before
            // checkpoint turns the overlay into an immutable base.
            let mut high = store
                .startup_xid_high_water_mark()
                .unwrap_or(0)
                .max(recovered_engine_xid);
            for name in store.list_collections() {
                let manager = store
                    .get_collection(&name)
                    .ok_or("recovered collection disappeared")?;
                let mut max_entity = 0u64;
                let mut max_row = 0u64;
                let mut max_sequence = 0u64;
                let mut has_entity = false;
                manager.try_for_each_entity(32 * 1024 * 1024, |entity| {
                    has_entity = true;
                    high = high.max(entity.max_transaction_id());
                    max_entity = max_entity.max(entity.id.raw());
                    max_sequence = max_sequence.max(entity.sequence_id);
                    if let crate::storage::EntityKind::TableRow { row_id, .. } = &entity.kind {
                        max_row = max_row.max(*row_id);
                    }
                    true
                })?;
                if !has_entity {
                    continue;
                }
                let entity_next = max_entity
                    .checked_add(1)
                    .ok_or("recovered entity IDs are exhausted")?;
                let row_next = max_row
                    .checked_add(1)
                    .ok_or("recovered row IDs are exhausted")?;
                let sequence_next = max_sequence
                    .checked_add(1)
                    .ok_or("recovered sequence IDs are exhausted")?;
                manager.restore_identity_counters(entity_next, row_next);
                manager.restore_sequence_id_next(sequence_next);
                store.register_entity_id(crate::storage::EntityId::new(max_entity));
            }
            ensure(
                high < u64::MAX,
                "recovered transaction high-water mark is exhausted",
            )?;
            store.remember_startup_xid_high_water_mark(high);
        }
        // Turbo WAL is an index projection, while the persisted entity owns
        // its content and metadata. Do not discard a vector that cannot be
        // rebuilt exactly from the recovered entities.
        for (collection, records) in store.replayed_turbo_inserts.lock().iter() {
            has_vector_cache = true;
            ensure(
                crate::runtime::vector_turbo_kind::is_turbo(&store, collection),
                "WAL vector collection is not a turbo collection",
            )?;
            for (id, vector) in records {
                let entity = store
                    .try_get(
                        collection,
                        crate::storage::EntityId::new(*id),
                        32 * 1024 * 1024,
                    )?
                    .ok_or("WAL vector has no recovered entity")?;
                let crate::storage::EntityData::Vector(data) = entity.data else {
                    return Err("WAL vector points to a non-vector entity".into());
                };
                ensure(
                    data.dense.len() == vector.len()
                        && data
                            .dense
                            .iter()
                            .zip(vector)
                            .all(|(a, b)| a.to_bits() == b.to_bits()),
                    "WAL vector differs from recovered entity",
                )?;
            }
        }
        has_vector_cache |= verify_turbo_snapshots(&staged_source, &store)?;
        probabilistic_deltas = store.take_replayed_probabilistic_deltas();
        store.persist()?;
    }
    if !probabilistic_deltas.is_empty() {
        let options = crate::RedDBOptions::persistent(&staged_source)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(guard.header.requires_disk_residency());
        let runtime = crate::RedDBRuntime::with_options(options)?;
        runtime.persist_offline_probabilistic_recovery(probabilistic_deltas)?;
        runtime.checkpoint()?;
        runtime.graceful_shutdown(false)?;
    }
    if has_vector_cache {
        scrub::verify_recovery_vector_pages(&staged_source)?;
    }
    let validated_dir = stage.join("validated");
    let mut report = compact_paged(&staged_source, &validated_dir)?;
    report.retired_boot_system_wal_actions = boot_wal.action_count();
    report.reconciled_system_collections = catalog_plan.reconciled_count();
    report.imported_system_records = catalog_plan.imported_count();
    let verified = scrub_paged(&validated_dir.join(name))?;
    ensure(
        verified.assets_verified
            && verified.trees.findings.is_empty()
            && verified.unclassified_pages == 0,
        "replayed store failed scrub",
    )?;
    if let Some(audit) = preserved_audit {
        restore_recovery_audit_logs(&audit, &validated_dir.join(name))?;
    }
    let final_path = destination.join(name);
    copy_sidecars(&validated_dir.join(name), &final_path, false)?;
    copy_physical_metadata_files(&validated_dir.join(name), &final_path)?;
    write_new(
        &destination.join("compaction.json"),
        report.machine_json().as_bytes(),
    )?;
    sync_directory(destination)?;
    std::fs::hard_link(validated_dir.join(name), &final_path)?;
    sync_directory(destination)?;
    // The published database must not retain a second pathname with a
    // different WAL family: future opens through that name would be unsafe.
    std::fs::remove_file(validated_dir.join(name))?;
    sync_directory(&validated_dir)?;
    std::fs::remove_dir_all(&stage)?;
    sync_directory(destination)?;
    Ok(report)
}

fn verify_wal_recovery_records(
    wal: &Path,
    retain_canonical_system_config: bool,
    boot_wal: &boot_system_wal::BootSystemWalPlan,
) -> Result<bool> {
    use crate::storage::wal::{WalReader, WalRecord};
    let mut pending_ownership = false;
    for entry in WalReader::open(wal)?.iter() {
        let (lsn, record) = entry?;
        match record {
            WalRecord::PageWrite { data, .. } => {
                verify_wal_recovery_action(&data, retain_canonical_system_config)?
            }
            WalRecord::TxCommitBatch { actions, .. } => {
                for (index, action) in actions.iter().enumerate() {
                    if !boot_wal.skips_action(lsn, index) {
                        verify_wal_recovery_action(action, retain_canonical_system_config)?;
                    }
                }
            }
            WalRecord::VectorInsert { collection, .. } => {
                ensure(
                    !retain_canonical_system_config || collection != "red_config",
                    "WAL references divergent legacy red_config",
                )?;
            }
            WalRecord::ProbabilisticDelta { name, .. } => {
                ensure(
                    !retain_canonical_system_config || name != "red_config",
                    "WAL references divergent legacy red_config",
                )?;
            }
            WalRecord::PageOwnership { .. } | WalRecord::FullPageImage { .. } => {
                pending_ownership = true
            }
            _ => {}
        }
    }
    Ok(pending_ownership)
}

fn verify_wal_recovery_action(bytes: &[u8], retain_canonical_system_config: bool) -> Result<()> {
    let action = f::decode_store_wal_action_frame(bytes)?;
    if retain_canonical_system_config {
        let name = match &action {
            f::StoreWalActionFrame::CreateCollection { name }
            | f::StoreWalActionFrame::DropCollection { name } => Some(name),
            f::StoreWalActionFrame::UpsertEntityRecord { collection, .. }
            | f::StoreWalActionFrame::DeleteEntityRecord { collection, .. }
            | f::StoreWalActionFrame::BulkUpsertEntityRecords { collection, .. }
            | f::StoreWalActionFrame::RefreshCollection { collection, .. } => Some(collection),
            f::StoreWalActionFrame::SetAuxMetadata { bytes } => {
                if bytes.first() == Some(&b'[') {
                    let contracts: crate::serde_json::Value = crate::serde_json::from_slice(bytes)?;
                    let contracts = contracts.as_array().ok_or("invalid WAL contract catalog")?;
                    ensure(
                        contracts.iter().all(|contract| {
                            contract
                                .get("name")
                                .and_then(crate::serde_json::Value::as_str)
                                != Some("red_config")
                        }),
                        "WAL references divergent legacy red_config",
                    )?;
                }
                None
            }
        };
        ensure(
            name.is_none_or(|name| name != "red_config"),
            "WAL references divergent legacy red_config",
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod canonical_config_wal_tests {
    use super::*;

    fn legacy_config_without_resume(path: &Path) -> crate::storage::unified::UnifiedStoreConfig {
        use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};

        let config = crate::storage::unified::UnifiedStoreConfig::default();
        {
            let store =
                crate::storage::unified::UnifiedStore::open_with_config(path, config.clone())
                    .expect("create legacy fixture");
            store
                .create_collection("cfg_legacy")
                .expect("create legacy config collection");
            store
                .insert_auto(
                    "cfg_legacy",
                    UnifiedEntity::new(
                        EntityId::new(1),
                        EntityKind::TableRow {
                            table: "red_config".into(),
                            row_id: 1,
                        },
                        EntityData::Row(RowData::with_names(
                            vec![
                                reddb_types::Value::text("red.auth.require_auth"),
                                reddb_types::Value::Boolean(true),
                            ],
                            vec!["key".into(), "value".into()],
                        )),
                    ),
                )
                .expect("insert legacy config row");
            store.persist().expect("publish prepared fixture");
        }

        let source = Arc::new(Source::open(path).expect("open prepared fixture"));
        let mut catalog = Catalog::read(&source).expect("read prepared catalog");
        assert!(!source.header.requires_disk_residency());
        assert!(
            catalog.resume.is_none(),
            "legacy fixture has no resume trailer"
        );
        let config_root = catalog
            .roots
            .iter_mut()
            .find(|root| root.collection == "cfg_legacy")
            .expect("legacy fixture root");
        config_root.collection = "red_config".into();
        let identity = catalog
            .roots
            .iter()
            .map(|root| (root.root_page, root.root_page))
            .collect();
        let encoded = catalog
            .encode_with_proofs(&identity, None)
            .expect("encode legacy catalog");
        drop(source);

        let pager = Pager::open(path, PagerConfig::default()).expect("open fixture pager");
        catalog::write_catalog(&pager, &encoded).expect("publish no-resume legacy catalog");
        pager.sync().expect("sync no-resume legacy catalog");
        drop(pager);
        crate::storage::operational_manifest::OperationalManifest::for_db_path(path)
            .rename_collections(&[("cfg_legacy", "red_config")])
            .expect("publish legacy operational name");

        let source = Arc::new(Source::open(path).expect("reopen no-resume fixture"));
        let catalog = Catalog::read(&source).expect("read no-resume catalog");
        assert!(catalog.resume.is_none());
        assert!(catalog
            .roots
            .iter()
            .any(|root| root.collection == "red_config"));
        config
    }

    #[test]
    fn canonical_compaction_prepares_legacy_catalog_without_resume_trailer() {
        let directory = tempfile::tempdir().expect("temporary store");
        let source = directory.path().join("data.rdb");
        let destination = directory.path().join("compacted");
        let config = legacy_config_without_resume(&source);
        let original = std::fs::read(&source).expect("source bytes");
        let snapshot = f::support_dir_for(&source).join("snapshots/legacy.tv");
        std::fs::create_dir_all(snapshot.parent().expect("snapshot directory"))
            .expect("legacy support layout");
        f::write_turboquant_snapshot(&snapshot, 2, 0x7155_8807_FED4_2913, 0, &[])
            .expect("valid legacy turbo snapshot");
        let snapshot_original = std::fs::read(&snapshot).expect("snapshot bytes");

        let report = compact_paged_canonical_system_config(&source, &destination)
            .expect("compact and prepare legacy catalog");

        assert_eq!(report.reconciled_system_collections, 1);
        assert_eq!(report.imported_system_records, 1);
        assert_eq!(std::fs::read(&source).unwrap(), original);
        let output = destination.join("data.rdb");
        assert_eq!(std::fs::read(&snapshot).unwrap(), snapshot_original);
        assert!(!f::support_dir_for(&output)
            .join("snapshots/legacy.tv")
            .exists());
        {
            let prepared = Arc::new(Source::open(&output).expect("inspect compacted store"));
            assert!(!prepared.header.requires_disk_residency());
            let catalog = Catalog::read(&prepared).expect("read compacted catalog");
            assert!(catalog.resume.is_none());
            assert!(catalog
                .roots
                .iter()
                .all(|root| root.collection != "red_config"));
        }
        for _ in 0..2 {
            let compacted =
                crate::storage::unified::UnifiedStore::open_with_config(&output, config.clone())
                    .expect("cold reopen compacted store");
            assert_eq!(compacted.list_collections(), vec!["red.config".to_string()]);
            assert_eq!(
                compacted.get_config("auth.require_auth"),
                Some(reddb_types::Value::Boolean(true))
            );
            assert_eq!(compacted.legacy_red_config_key_count().unwrap(), 0);
        }
    }

    #[test]
    fn compaction_progress_is_machine_readable() {
        let directory = tempfile::tempdir().expect("progress directory");
        write_compaction_progress(directory.path(), "rewrite", 2, 5, 1_000)
            .expect("write progress");
        let progress: crate::serde_json::Value = crate::serde_json::from_slice(
            &std::fs::read(directory.path().join("compaction.progress.json"))
                .expect("progress file"),
        )
        .expect("progress JSON");
        assert_eq!(progress["phase"].as_str(), Some("rewrite"));
        assert_eq!(progress["completed_trees"].as_u64(), Some(2));
        assert_eq!(progress["total_trees"].as_u64(), Some(5));
        assert_eq!(progress["records"].as_u64(), Some(1_000));
    }

    #[test]
    fn every_legacy_collection_action_is_rejected_before_name_normalization() {
        use f::StoreWalActionFrame as Action;

        let actions = [
            Action::CreateCollection {
                name: "red_config".into(),
            },
            Action::DropCollection {
                name: "red_config".into(),
            },
            Action::UpsertEntityRecord {
                collection: "red_config".into(),
                record: vec![1],
            },
            Action::DeleteEntityRecord {
                collection: "red_config".into(),
                entity_id: 1,
            },
            Action::BulkUpsertEntityRecords {
                collection: "red_config".into(),
                records: vec![vec![1]],
            },
            Action::RefreshCollection {
                collection: "red_config".into(),
                records: vec![vec![1]],
            },
        ];
        for action in actions {
            let bytes = f::encode_store_wal_action_frame(&action).unwrap();
            assert!(verify_wal_recovery_action(&bytes, false).is_ok());
            assert!(verify_wal_recovery_action(&bytes, true)
                .unwrap_err()
                .to_string()
                .contains("WAL references divergent legacy red_config"));
        }
        let canonical = f::encode_store_wal_action_frame(&Action::DeleteEntityRecord {
            collection: "red.config".into(),
            entity_id: 1,
        })
        .unwrap();
        assert!(verify_wal_recovery_action(&canonical, true).is_ok());
        let legacy_contract = f::encode_store_wal_action_frame(&Action::SetAuxMetadata {
            bytes: br#"[{"name":"red\u005fconfig"}]"#.to_vec(),
        })
        .unwrap();
        assert!(verify_wal_recovery_action(&legacy_contract, true).is_err());
    }
}

fn verify_turbo_snapshots(
    path: &Path,
    store: &crate::storage::unified::UnifiedStore,
) -> Result<bool> {
    let snapshots = f::support_dir_for(path).join("snapshots");
    if !snapshots.exists() {
        return Ok(false);
    }
    let mut found = false;
    for entry in std::fs::read_dir(snapshots)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            continue;
        }
        found = true;
        let path = entry.path();
        let name = path
            .file_stem()
            .and_then(|name| name.to_str())
            .ok_or("invalid turbo snapshot name")?;
        ensure(
            crate::runtime::vector_turbo_kind::is_turbo(store, name),
            "snapshot has no turbo collection",
        )?;
        let length = entry.metadata()?.len();
        ensure(
            length <= 64 * 1024 * 1024,
            "turbo snapshot exceeds recovery budget",
        )?;
        let mut header = [0u8; f::TURBOQUANT_SNAPSHOT_HEADER_BYTES];
        File::open(&path)?.read_exact(&mut header)?;
        let dim = u32::from_le_bytes(header[12..16].try_into()?);
        let count = u64::from_le_bytes(header[32..40].try_into()?);
        let record_size = u64::from(dim)
            .checked_mul(4)
            .and_then(|v| v.checked_add(12))
            .ok_or("snapshot dimension overflow")?;
        let expected = count
            .checked_mul(record_size)
            .and_then(|v| v.checked_add(header.len() as u64))
            .ok_or("snapshot length overflow")?;
        ensure(expected == length, "invalid turbo snapshot length")?;
        let payload = f::read_turboquant_snapshot(
            &path,
            dim,
            crate::runtime::vector_turbo_kind::TURBO_CODEC_SEED,
        )?;
        for (id, vector) in payload.vectors {
            let entity = store
                .try_get(name, crate::storage::EntityId::new(id), 32 * 1024 * 1024)?
                .ok_or("snapshot vector has no recovered entity")?;
            let crate::storage::EntityData::Vector(data) = entity.data else {
                return Err("snapshot points to a non-vector entity".into());
            };
            ensure(
                data.dense.len() == vector.len()
                    && data
                        .dense
                        .iter()
                        .zip(&vector)
                        .all(|(a, b)| a.to_bits() == b.to_bits()),
                "snapshot vector differs from recovered entity",
            )?;
        }
        // This verified cache predates WAL replay. Rebuild it from the durable
        // entities instead of allowing a stale snapshot to hide recovered rows.
        std::fs::remove_file(path)?;
    }
    Ok(found)
}

fn wal_has_records(path: &Path) -> Result<bool> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len() > f::WAL_FILE_HEADER_BYTES as u64),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn replay_engine_wal_on_copy(pager: &Pager, path: &Path) -> Result<u64> {
    use crate::storage::wal::{WalReader, WalRecord};
    let mut transactions = std::collections::HashMap::new();
    let mut last_lsn = 0;
    let mut highest_tx = 0u64;
    let header = pager.header()?;
    let mut target_seen = !header.checkpoint_in_progress;
    for item in WalReader::open(path)?.iter() {
        let (lsn, record) = item?;
        last_lsn = lsn;
        target_seen |= lsn == header.checkpoint_target_lsn;
        match record {
            WalRecord::Begin { tx_id } => {
                highest_tx = highest_tx.max(tx_id);
                transactions.insert(tx_id, false);
            }
            WalRecord::Commit { tx_id } => {
                highest_tx = highest_tx.max(tx_id);
                transactions.insert(tx_id, true);
            }
            WalRecord::Rollback { tx_id } => {
                highest_tx = highest_tx.max(tx_id);
                transactions.remove(&tx_id);
            }
            WalRecord::PageWrite { tx_id, .. } => highest_tx = highest_tx.max(tx_id),
            _ => {}
        }
    }
    ensure(
        target_seen,
        "engine WAL does not contain the interrupted checkpoint target",
    )?;
    // Store only the LSN of each latest committed page, not every page image.
    let mut latest = std::collections::HashMap::new();
    for item in WalReader::open(path)?.iter() {
        let (lsn, record) = item?;
        if let WalRecord::PageWrite { tx_id, page_id, .. } = record {
            if transactions.get(&tx_id).copied().unwrap_or(false) {
                latest.insert(page_id, lsn);
            }
        }
    }
    ensure(
        !header.checkpoint_in_progress || !latest.is_empty(),
        "interrupted checkpoint has no committed page images",
    )?;
    if !latest.is_empty() {
        pager.set_checkpoint_in_progress(true, last_lsn)?;
        for item in WalReader::open(path)?.iter() {
            let (lsn, record) = item?;
            if let WalRecord::PageWrite { page_id, data, .. } = record {
                if latest.get(&page_id) == Some(&lsn) {
                    pager.write_page(page_id, Page::from_slice(&data)?)?;
                }
            }
        }
        pager.sync()?;
        pager.complete_checkpoint(last_lsn)?;
    }
    Ok(highest_tx)
}

fn copy_physical_metadata_files(source: &Path, destination: &Path) -> Result<()> {
    for (old, new) in [
        (
            f::physical_metadata_binary_path(source),
            f::physical_metadata_binary_path(destination),
        ),
        (
            f::physical_metadata_json_path(source),
            f::physical_metadata_json_path(destination),
        ),
    ] {
        match std::fs::symlink_metadata(&old) {
            Ok(stat) => {
                ensure(
                    stat.is_file() && stat.len() <= 64 * 1024 * 1024,
                    "invalid physical metadata sidecar",
                )?;
                let mut input = File::open(&old)?;
                let mut output = create_new(&new)?;
                std::io::copy(&mut input, &mut output)?;
                output.sync_all()?;
                drop(output);
                verify_file_copy(&old, &new)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn compact_paged_inner(
    source: &Path,
    destination: &Path,
    salvage: Option<&PagedIndexSalvageReport>,
    lost_collections: Option<&PagedCollectionSalvageReport>,
    retain_canonical_system_config: bool,
) -> Result<CompactionReport> {
    let source_path = source.canonicalize()?;
    let parent = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    for source_directory in [
        f::support_dir_for(&source_path),
        source_path.with_file_name(format!("{}.ops", f::data_file_name(&source_path))),
    ] {
        if source_directory.exists() {
            ensure(
                !parent.starts_with(source_directory.canonicalize()?),
                "destination is inside source storage",
            )?;
        }
    }
    let source = Arc::new(Source::open(&source_path)?);
    let mut catalog = Catalog::read(&source)?;
    let prepare_legacy_catalog = retain_canonical_system_config && catalog.resume.is_none();
    let had_legacy_system_config = catalog
        .roots
        .iter()
        .any(|root| root.collection == "red_config");
    let had_canonical_system_config = catalog
        .roots
        .iter()
        .any(|root| root.collection == "red.config");
    let migrated_system_config = retain_canonical_system_config && had_legacy_system_config;
    if prepare_legacy_catalog {
        let legacy_roots = catalog
            .roots
            .iter()
            .filter(|root| root.collection == "red_config")
            .count();
        let canonical_roots = catalog
            .roots
            .iter()
            .filter(|root| root.collection == "red.config")
            .count();
        ensure(
            legacy_roots <= 1 && canonical_roots <= 1,
            "canonical config migration requires unique config roots",
        )?;
        ensure(
            legacy_roots + canonical_roots > 0,
            "canonical config migration requires a config root",
        )?;
        ensure(
            salvage.is_none() && lost_collections.is_none(),
            "legacy catalog preparation cannot be combined with salvage",
        )?;
        ensure(
            !wal_has_records(&f::unified_wal_path(&source_path))?
                && !wal_has_records(&f::engine_wal_path(&source_path))?,
            "legacy catalog preparation requires checkpointed WALs",
        )?;
        if migrated_system_config {
            catalog.verify_alias_has_no_references("red_config")?;
        }
    }
    let both_system_config_trees_populated = catalog.resume.as_ref().is_some_and(|resume| {
        resume
            .collections
            .get("red_config")
            .is_some_and(|state| state.entities > 0)
            && resume
                .collections
                .get("red.config")
                .is_some_and(|state| state.entities > 0)
    });
    let mut migrated_system_config_records = 0;
    if retain_canonical_system_config && !prepare_legacy_catalog {
        if both_system_config_trees_populated {
            catalog.retain_canonical_system_config()?;
        } else {
            migrated_system_config_records = catalog.migrate_legacy_system_config()?;
        }
    }
    ensure(
        !source.header.requires_disk_residency()
            || catalog.resume.is_some()
            || prepare_legacy_catalog,
        "prepared disk-resident file has no resume catalog",
    )?;
    if let Some(salvage) = salvage {
        let resume = catalog
            .resume
            .as_mut()
            .ok_or("index recovery requires a resume catalog")?;
        for finding in &salvage.indexes {
            let state = resume
                .collections
                .get_mut(&finding.collection)
                .ok_or("index collection missing from resume")?;
            let index = state
                .secondary_indices
                .remove(&finding.index)
                .ok_or("index missing from resume")?;
            ensure(
                index.root_page == finding.root_page,
                "index root changed during salvage",
            )?;
        }
    }
    if let Some(losses) = lost_collections {
        ensure(
            catalog.resume.is_none() && !catalog.has_cross_references(),
            "collection recovery requires a reference-free legacy catalog",
        )?;
        for loss in &losses.collections {
            let root = catalog
                .roots
                .iter_mut()
                .find(|root| root.collection == loss.collection)
                .ok_or("collection missing from catalog")?;
            ensure(
                root.root_page == loss.root_page,
                "collection root changed during salvage",
            )?;
            if loss.skipped_pages == [loss.root_page] {
                root.root_page = 0;
            }
        }
    }
    let name = source_path
        .file_name()
        .ok_or("source filename is missing")?;
    // Exclusive creation prevents clobbering files, symlinks and other runs.
    std::fs::create_dir(destination)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o700))?;
    }
    let total_trees = catalog.roots.len()
        + catalog.resume.as_ref().map_or(0, |resume| {
            resume
                .collections
                .values()
                .map(|state| {
                    usize::from(state.key_index_root.is_some()) + state.secondary_indices.len()
                })
                .sum::<usize>()
        });
    let mut completed_trees = 0usize;
    write_compaction_progress(destination, "rewrite", completed_trees, total_trees, 0)?;
    let output = destination.join(name);
    let temporary = destination.join(".compacting.rdb");
    ensure(output != temporary, "reserved compaction source filename")?;
    let target = Arc::new(Pager::open(
        &temporary,
        PagerConfig {
            cache_size: 1024,
            disk_residency: source.header.requires_disk_residency(),
            ..PagerConfig::default()
        },
    )?);
    let mut roots = BTreeMap::new();
    if source.header.required_capabilities & f::file_format::FILE_CAPABILITY_TREE_PROOFS != 0 {
        target.fence_required_capabilities(
            f::file_format::FILE_CAPABILITY_TREE_PROOFS
                | f::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
        )?;
    }
    let mut tree_proofs = f::page_proof::CatalogProofs::new();
    let mut recovered_trees = BTreeMap::new();
    let mut records = 0;
    let mut repaired_leaf_backlinks = 0;
    let mut legacy_config_records = 0;
    let mut canonical_config_records = 0;
    for collection in &catalog.roots {
        let loss = lost_collections.and_then(|report| {
            report
                .collections
                .iter()
                .find(|loss| loss.collection == collection.collection && collection.root_page != 0)
        });
        let count = if let Some(loss) = loss {
            let (count, hash) =
                rewrite_recoverable_tree(&source, &target, loss, &mut roots, &mut tree_proofs)?;
            recovered_trees.insert(loss.root_page, (count, hash));
            count
        } else {
            rewrite_tree(
                &source,
                &target,
                collection.root_page,
                &mut roots,
                &mut repaired_leaf_backlinks,
                &mut tree_proofs,
            )?
        };
        if let Some(resume) = &catalog.resume {
            ensure(
                resume.collections[&collection.collection].entities == count,
                "collection count disagrees with resume",
            )?;
        }
        if prepare_legacy_catalog {
            match collection.collection.as_str() {
                "red_config" => legacy_config_records = count,
                "red.config" => canonical_config_records = count,
                _ => {}
            }
        }
        records += count;
        completed_trees += 1;
        write_compaction_progress(
            destination,
            "rewrite",
            completed_trees,
            total_trees,
            records,
        )?;
    }
    if let Some(resume) = &catalog.resume {
        for state in resume.collections.values() {
            if let Some(root) = state.key_index_root {
                let count = rewrite_tree(
                    &source,
                    &target,
                    root,
                    &mut roots,
                    &mut repaired_leaf_backlinks,
                    &mut tree_proofs,
                )?;
                records += count;
                completed_trees += 1;
                write_compaction_progress(
                    destination,
                    "rewrite",
                    completed_trees,
                    total_trees,
                    records,
                )?;
            }
            for index in state.secondary_indices.values() {
                let count = rewrite_tree(
                    &source,
                    &target,
                    index.root_page,
                    &mut roots,
                    &mut repaired_leaf_backlinks,
                    &mut tree_proofs,
                )?;
                records += count;
                completed_trees += 1;
                write_compaction_progress(
                    destination,
                    "rewrite",
                    completed_trees,
                    total_trees,
                    records,
                )?;
            }
        }
    }
    if prepare_legacy_catalog {
        ensure(
            legacy_config_records == 0 || canonical_config_records == 0,
            "both red_config and red.config contain records; refusing lossy migration",
        )?;
        if legacy_config_records > 0 {
            migrated_system_config_records = usize::try_from(legacy_config_records)?;
        }
    }
    write_compaction_progress(destination, "assets", completed_trees, total_trees, records)?;
    let mut assets = assets::Assets::new(&source, &target);
    assets.vault()?;
    let physical = assets.physical()?;
    let internal = internal_metadata::read(&source, &catalog)?;
    let rewritten_document = assets.metadata(
        &source_path,
        Some(&output),
        internal.as_ref().map(|record| record.document.as_str()),
    )?;
    let mut rewritten_metadata = None;
    if let (Some(record), Some(document)) = (internal, rewritten_document) {
        let old_root = record.root;
        let key = record.key.clone();
        let value = record.rewrite(document)?;
        let previous_root = roots[&old_root];
        let tree = match tree_proofs.get(&previous_root).copied() {
            Some(proof) => BTree::with_verified_root(Arc::clone(&target), previous_root, proof)?,
            None => BTree::with_root(Arc::clone(&target), previous_root),
        };
        tree.upsert(&key, &value)?;
        tree_proofs.remove(&previous_root);
        remember_output_proof(&tree, &mut tree_proofs)?;
        roots.insert(old_root, tree.root_page_id());
        rewritten_metadata = Some((old_root, key, value));
    }
    catalog.claim_retired(&source)?;
    if salvage.is_some() || lost_collections.is_some() {
        if let Some(salvage) = salvage {
            for index in &salvage.indexes {
                if index.root_page != 0 {
                    if source.claim_published_tree(index.root_page)? {
                        continue;
                    }
                    match source.raw_page(index.root_page, true) {
                        Ok(_) => {
                            let tree = source.tree(index.root_page)?;
                            let skipped = tree.visit_recoverable_leaves(
                                |id| {
                                    source.claim(id).map_err(|error| {
                                        reddb_engine::storage::btree::BTreeError::Corrupted(
                                            error.to_string(),
                                        )
                                    })
                                },
                                |_, _| Ok(()),
                            )?;
                            ensure(
                                !skipped.is_empty(),
                                "index damage is not a verified leaf checksum failure",
                            )?;
                        }
                        Err(error) => {
                            ensure(
                                matches!(
                                    error.downcast_ref::<reddb_engine::storage::page::PageError>(),
                                    Some(
                                        reddb_engine::storage::page::PageError::ChecksumMismatch { .. }
                                    )
                                ),
                                "index root failure is not a checksum mismatch",
                            )?;
                            ensure(
                                source.raw_page(index.root_page, false)?.page_type()?
                                    == PageType::BTreeLeaf,
                                "damaged interior index root cannot be recovered",
                            )?;
                            source.claim(index.root_page)?;
                        }
                    }
                }
            }
        }
        if let Some(losses) = lost_collections {
            for collection in &losses.collections {
                if collection.skipped_pages == [collection.root_page]
                    && !source.claim_published_tree(collection.root_page)?
                {
                    source.claim(collection.root_page)?;
                }
            }
        }
        ensure(
            source.unclaimed_pages() == 0,
            "unclassified source pages require separate recovery verification",
        )?;
    }
    // The unpublished output has no readers or prior authoritative generation.
    let (pending, _) = target.deferred_reclamation_pages()?;
    target.complete_deferred_publication(&[], &pending)?;
    let enabled =
        target.header()?.required_capabilities & f::file_format::FILE_CAPABILITY_TREE_PROOFS != 0;
    catalog::write_catalog(
        &target,
        &catalog.encode_with_proofs(&roots, enabled.then_some(&tree_proofs))?,
    )?;
    target.update_physical_header(physical)?;
    let capabilities = (source.header.required_capabilities
        & !f::file_format::FILE_CAPABILITY_RECOVERY_READ_ONLY)
        | if source.header.requires_disk_residency() {
            f::FILE_CAPABILITY_DISK_RESIDENCY
        } else {
            0
        };
    if capabilities != 0 {
        target.fence_required_capabilities(capabilities)?;
    }
    target.fence_file_format_version(source.header.version.max(target.header()?.version))?;
    target.sync()?;
    // Preserve source schema/LSN, but retain the newly allocated page boundary.
    for _ in 0..2 {
        target.commit_superblock(|slot| {
            let mut header = f::decode_published_database_header(slot).map_err(|error| {
                reddb_engine::storage::pager::PagerError::InvalidDatabase(error.to_string())
            })?;
            header.schema_version = source.header.schema_version;
            header.checkpoint_lsn = source.header.checkpoint_lsn;
            f::encode_database_header(slot, &header).map_err(|error| {
                reddb_engine::storage::pager::PagerError::InvalidDatabase(error.to_string())
            })
        })?;
    }
    if lost_collections.is_some() || source.header.is_recovery_read_only() {
        // Both copies must be fenced before the recovered filename is published.
        // Old engines reject this newer version; this engine admits it read-only.
        target.fence_required_capabilities(f::file_format::FILE_CAPABILITY_RECOVERY_READ_ONLY)?;
    }
    let assets_verification = assets.into_verification();
    drop(target);
    write_compaction_progress(destination, "verify", completed_trees, total_trees, records)?;
    let reopened = Arc::new(Source::open(&temporary)?);
    if salvage.is_some() || lost_collections.is_some() {
        salvage::verify_vault(&temporary, &reopened)?;
    }
    ensure(
        reopened.header.physical == physical,
        "rewritten physical header failed parity",
    )?;
    let rewritten_catalog = Catalog::read(&reopened)?;
    ensure(
        rewritten_catalog.encode(&identity_roots(&roots))?
            == catalog.encode_with_proofs(&roots, enabled.then_some(&tree_proofs))?,
        "rewritten catalog differs from source",
    )?;
    for (&old, &new) in &roots {
        if let Some((count, hash)) = recovered_trees.get(&old) {
            verify_recovered_tree(&reopened, new, *count, *hash)?;
        } else {
            verify_tree(
                &source,
                &reopened,
                old,
                new,
                rewritten_metadata.as_ref().filter(|record| record.0 == old),
            )?;
        }
    }
    for (id, expected, checksum) in assets_verification {
        let page = reopened.raw_page(id, checksum)?;
        if id != 2 {
            reopened.claim(id)?;
        }
        ensure(
            blake3::hash(page.content()) == expected,
            "native asset failed readback parity",
        )?;
    }
    let mut report = CompactionReport {
        retired_boot_system_wal_actions: 0,
        reconciled_system_collections: usize::from(migrated_system_config),
        imported_system_records: migrated_system_config_records,
        source_bytes: source.bytes,
        destination_bytes: reopened.bytes,
        source_allocated_bytes: allocated_bytes(&source_path)?,
        destination_allocated_bytes: allocated_bytes(&temporary)?,
        records,
        trees: roots.len(),
        repaired_leaf_backlinks,
    };
    drop(reopened);
    copy_sidecars(&source_path, &output, false)?;
    if retain_canonical_system_config && had_legacy_system_config {
        let operational_path = output.with_file_name(format!("{}.ops", f::data_file_name(&output)));
        if operational_path.exists() {
            let collision = if !had_canonical_system_config || migrated_system_config_records > 0 {
                ("red_config", "red.config", "red.config")
            } else {
                ("red.config", "red_config", "red.config")
            };
            crate::storage::operational_manifest::OperationalManifest::for_db_path(&output)
                .reconcile_collection_collisions(&[collision])?;
        }
    }
    if !prepare_legacy_catalog {
        write_new(
            &destination.join("compaction.json"),
            report.machine_json().as_bytes(),
        )?;
    }
    if let Some(salvage) = salvage {
        write_new(
            &destination.join("salvage.json"),
            salvage.machine_json().as_bytes(),
        )?;
    }
    if let Some(losses) = lost_collections {
        write_new(
            &destination.join("salvage.json"),
            losses.machine_json().as_bytes(),
        )?;
    }
    sync_directory(destination)?;
    write_compaction_progress(
        destination,
        "publish",
        completed_trees,
        total_trees,
        records,
    )?;
    // hard_link is create-new even if an unexpected file appears during work.
    std::fs::hard_link(&temporary, &output)?;
    sync_directory(destination)?;
    std::fs::remove_file(&temporary)?;
    sync_directory(destination)?;
    if prepare_legacy_catalog {
        write_compaction_progress(
            destination,
            "prepare",
            completed_trees,
            total_trees,
            records,
        )?;
        let config = crate::storage::unified::UnifiedStoreConfig {
            resident_memory_bytes_max: source
                .header
                .requires_disk_residency()
                .then_some(64 * 1024 * 1024),
            ..Default::default()
        };
        {
            let prepared =
                crate::storage::unified::UnifiedStore::open_with_config(&output, config)?;
            prepared.persist()?;
        }
        let verified = scrub_paged(&output)?;
        ensure(
            verified.assets_verified
                && verified.trees.findings.is_empty()
                && verified.unclassified_pages == 0,
            "prepared legacy catalog failed scrub",
        )?;
        let prepared = Arc::new(Source::open(&output)?);
        let prepared_catalog = Catalog::read(&prepared)?;
        ensure(
            !source.header.requires_disk_residency() || prepared_catalog.resume.is_some(),
            "disk-resident legacy catalog preparation did not publish a resume catalog",
        )?;
        ensure(
            prepared_catalog
                .roots
                .iter()
                .all(|root| root.collection != "red_config")
                && prepared_catalog
                    .roots
                    .iter()
                    .any(|root| root.collection == "red.config"),
            "legacy config identity survived catalog preparation",
        )?;
        drop(prepared);
        report.destination_bytes = std::fs::metadata(&output)?.len();
        report.destination_allocated_bytes = allocated_bytes(&output)?;
        report.records = verified.trees.records_verified;
        report.trees = usize::try_from(verified.trees.trees_verified)?;
        write_new(
            &destination.join("compaction.json"),
            report.machine_json().as_bytes(),
        )?;
        sync_directory(destination)?;
    }
    if let Some(parent) = destination.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_directory(parent)?;
    }
    write_compaction_progress(
        destination,
        "complete",
        completed_trees,
        total_trees,
        records,
    )?;
    sync_directory(destination)?;
    std::fs::remove_file(destination.join("compaction.progress.json"))?;
    sync_directory(destination)?;
    Ok(report)
}

fn write_compaction_progress(
    destination: &Path,
    phase: &str,
    completed_trees: usize,
    total_trees: usize,
    records: u64,
) -> Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(destination.join("compaction.progress.json"))?;
    write!(
        file,
        "{{\"phase\":\"{phase}\",\"completed_trees\":{completed_trees},\"total_trees\":{total_trees},\"records\":{records}}}"
    )?;
    file.flush()?;
    Ok(())
}
fn identity_roots(roots: &BTreeMap<u32, u32>) -> BTreeMap<u32, u32> {
    roots.values().map(|root| (*root, *root)).collect()
}

fn hash_record(hasher: &mut blake3::Hasher, key: &[u8], value: &[u8]) {
    hasher.update(&(key.len() as u64).to_le_bytes());
    hasher.update(key);
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn new_output_tree(target: &Arc<Pager>) -> Result<BTree<Pager>> {
    if target.header()?.required_capabilities & f::file_format::FILE_CAPABILITY_TREE_PROOFS != 0 {
        Ok(BTree::new_verified(Arc::clone(target))?)
    } else {
        Ok(BTree::new(Arc::clone(target)))
    }
}

fn remember_output_proof(
    tree: &BTree<Pager>,
    proofs: &mut f::page_proof::CatalogProofs,
) -> Result<()> {
    if let Some((root, proof)) = tree.seal_page_proofs()? {
        if root != 0 {
            ensure(
                proofs.insert(root, proof).is_none(),
                "duplicate output tree proof",
            )?;
        }
    }
    Ok(())
}

fn rewrite_recoverable_tree(
    source: &Arc<Source>,
    target: &Arc<Pager>,
    loss: &PagedCollectionLoss,
    roots: &mut BTreeMap<u32, u32>,
    proofs: &mut f::page_proof::CatalogProofs,
) -> Result<(u64, blake3::Hash)> {
    ensure(
        !roots.contains_key(&loss.root_page),
        "duplicate live tree owner",
    )?;
    let original = source.tree(loss.root_page)?;
    let destination = new_output_tree(target)?;
    let mut hash = blake3::Hasher::new();
    let mut count = 0u64;
    let mut batch = Vec::new();
    let mut size = 0usize;
    let skipped = original.visit_recoverable_leaves(
        |id| {
            source.claim(id).map_err(|error| {
                reddb_engine::storage::btree::BTreeError::Corrupted(error.to_string())
            })
        },
        |key, value| {
            hash_record(&mut hash, &key, &value);
            size += key.len() + value.len();
            batch.push((key, value));
            count += 1;
            if size >= 1024 * 1024 || batch.len() >= 512 {
                destination.bulk_insert_sorted(&batch)?;
                batch.clear();
                size = 0;
            }
            Ok(())
        },
    )?;
    ensure(
        skipped == loss.skipped_pages,
        "damaged pages changed during recovery",
    )?;
    destination.bulk_insert_sorted(&batch)?;
    remember_output_proof(&destination, proofs)?;
    roots.insert(loss.root_page, destination.root_page_id());
    Ok((count, hash.finalize()))
}

fn verify_recovered_tree(
    source: &Arc<Source>,
    root: u32,
    count: u64,
    expected: blake3::Hash,
) -> Result<()> {
    let tree = source.tree(root)?;
    let (owned, _) = inventory_tree(source, &tree, false)?;
    ensure(owned == count, "recovered tree record count differs")?;
    let mut cursor = tree.cursor_first()?;
    let mut hash = blake3::Hasher::new();
    let mut actual = 0u64;
    while let Some((key, value)) = cursor.next_with_budget(32 * 1024 * 1024)? {
        hash_record(&mut hash, &key, &value);
        actual += 1;
        ensure(actual <= count, "recovered tree has extra records")?;
    }
    ensure(
        actual == count && hash.finalize() == expected,
        "recovered tree failed record parity",
    )
}

fn rewrite_tree(
    source: &Arc<Source>,
    target: &Arc<Pager>,
    root: u32,
    roots: &mut BTreeMap<u32, u32>,
    repaired_leaf_backlinks: &mut u64,
    proofs: &mut f::page_proof::CatalogProofs,
) -> Result<u64> {
    if root == 0 {
        return Ok(0);
    }
    ensure(!roots.contains_key(&root), "duplicate live tree owner")?;
    let tree = source.tree(root)?;
    let (expected, repairs) = inventory_tree(source, &tree, true)?;
    *repaired_leaf_backlinks += repairs;
    let destination = new_output_tree(target)?;
    let mut cursor = tree.cursor_first()?;
    let mut count = 0;
    let mut previous: Option<Vec<u8>> = None;
    let mut batch = Vec::new();
    let mut bytes = 0;
    while let Some((key, value)) = cursor.next_with_budget(32 * 1024 * 1024)? {
        ensure(
            previous.as_ref().is_none_or(|old| old < &key),
            "source tree keys are not strictly ordered",
        )?;
        previous = Some(key.clone());
        bytes += key.len() + value.len();
        batch.push((key, value));
        count += 1;
        ensure(
            count <= expected,
            "tree cursor exceeds structural inventory",
        )?;
        if bytes >= 1024 * 1024 || batch.len() >= 512 {
            destination.bulk_insert_sorted(&batch)?;
            batch.clear();
            bytes = 0;
        }
    }
    destination.bulk_insert_sorted(&batch)?;
    remember_output_proof(&destination, proofs)?;
    ensure(count == expected, "tree cursor omits owned records")?;
    roots.insert(root, destination.root_page_id());
    Ok(count)
}
// Interior ownership and forward traversal must agree exactly. Old split code
// omitted the successor backlink update; that redundant edge can be rebuilt
// without guessing any ownership or key/value. Never repair forward omissions.
fn inventory_tree(
    source: &Source,
    tree: &BTree<Source>,
    allow_backlinks: bool,
) -> Result<(u64, u64)> {
    let pages = tree.retired_pages()?;
    let mut leaves = Vec::new();
    let mut expected = 0u64;
    for id in pages {
        source.claim(id)?;
        let page = source.raw_page(id, true)?;
        if page.page_type()? == PageType::BTreeLeaf {
            leaves.push((id, number(page.content(), 0)?, number(page.content(), 4)?));
            expected += u64::from(page.cell_count());
        }
    }
    // Ownership traversal is right-to-left. A cursor follows the independent
    // leaf chain; prove it visits exactly the structurally owned leaves.
    leaves.reverse();
    let mut repaired = 0;
    for (index, &(id, previous, next)) in leaves.iter().enumerate() {
        ensure(
            next == leaves.get(index + 1).map_or(0, |leaf| leaf.0),
            &format!(
                "broken forward leaf chain at page {id}, root {}",
                tree.root_page_id()
            ),
        )?;
        if previous != index.checked_sub(1).map_or(0, |i| leaves[i].0) {
            ensure(
                allow_backlinks,
                &format!("broken backward leaf chain at page {id}"),
            )?;
            repaired += 1;
        }
    }
    Ok((expected, repaired))
}
fn verify_tree(
    source: &Arc<Source>,
    destination: &Arc<Source>,
    old: u32,
    new: u32,
    rewritten: Option<&(u32, Vec<u8>, Vec<u8>)>,
) -> Result<()> {
    let old = source.tree(old)?;
    let new = destination.tree(new)?;
    inventory_tree(destination, &new, false)?;
    let mut left = old.cursor_first()?;
    let mut right = new.cursor_first()?;
    loop {
        let mut expected = left.next_with_budget(32 * 1024 * 1024)?;
        if let (Some((key, value)), Some((_, rewritten_key, rewritten_value))) =
            (&mut expected, rewritten)
        {
            if key == rewritten_key {
                *value = rewritten_value.clone();
            }
        }
        let actual = right.next_with_budget(32 * 1024 * 1024)?;
        ensure(
            expected == actual,
            "compacted tree failed complete key/value parity",
        )?;
        if expected.is_none() {
            return Ok(());
        }
    }
}
fn copy_sidecars(source: &Path, destination: &Path, recovery: bool) -> Result<()> {
    // These files contain logical records, not physical page addresses. Empty
    // checkpointed WALs also preserve their version exactly.
    for (old, new) in [
        (
            f::unified_wal_path(source),
            f::unified_wal_path(destination),
        ),
        (f::engine_wal_path(source), f::engine_wal_path(destination)),
        (
            f::logical_wal_path(source),
            f::logical_wal_path(destination),
        ),
        (
            f::legacy_logical_slots_path(source),
            f::legacy_logical_slots_path(destination),
        ),
    ] {
        match File::open(&old) {
            Ok(_) => copy_file_verified(&old, &new)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    copy_audit_log_family(source, destination)?;
    let support = f::support_dir_for(source);
    if support.exists() {
        if recovery {
            validate_recovery_support(&support, 0, false)?;
            copy_recovery_support(&support, &f::support_dir_for(destination))?;
        } else {
            validate_compaction_support(&support, 0, false)?;
            copy_compaction_support(&support, &f::support_dir_for(destination), 0, false)?;
        }
    }
    let old = source.with_file_name(format!("{}.ops", f::data_file_name(source)));
    let new = destination.with_file_name(format!("{}.ops", f::data_file_name(destination)));
    if old.exists() {
        f::OperationalManifest::for_db_path(source).verify_owned_for_copy()?;
        copy_directory(&old, &new, 0)?;
    }
    Ok(())
}

fn detach_recovery_audit_logs(source: &Path, stage: &Path) -> Result<Option<PathBuf>> {
    let family = audit_log_family(source)?;
    if family.is_empty() {
        return Ok(None);
    }
    let preserved = stage.join("preserved-audit");
    std::fs::create_dir(&preserved)?;
    for audit in family {
        let name = audit.file_name().ok_or("audit log filename is missing")?;
        std::fs::rename(&audit, preserved.join(name))?;
    }
    sync_directory(&preserved)?;
    sync_directory(stage)?;
    Ok(Some(preserved))
}

fn restore_recovery_audit_logs(preserved: &Path, destination: &Path) -> Result<()> {
    let parent = destination
        .parent()
        .ok_or("destination parent is missing")?;
    for entry in std::fs::read_dir(preserved)? {
        let entry = entry?;
        ensure(
            entry.file_type()?.is_file(),
            "preserved audit log must be a regular file",
        )?;
        copy_file_verified(&entry.path(), &parent.join(entry.file_name()))?;
    }
    sync_directory(parent)
}

fn copy_file_verified(source: &Path, destination: &Path) -> Result<()> {
    let mut input = File::open(source)?;
    let mut output = create_new(destination)?;
    std::io::copy(&mut input, &mut output)?;
    output.sync_all()?;
    verify_file_copy(source, destination)
}

fn audit_log_family(data_path: &Path) -> Result<Vec<PathBuf>> {
    audit_log_family_at(f::legacy_audit_log_path(data_path))
}

/// Rotated archives of `active` in rotation order, then `active` itself.
fn audit_log_family_at(active: PathBuf) -> Result<Vec<PathBuf>> {
    let parent = active.parent().ok_or("audit log parent is missing")?;
    let mut rotated = Vec::new();
    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(timestamp) = f::parse_audit_log_rotated_timestamp(&active, name) else {
            continue;
        };
        ensure(
            entry.file_type()?.is_file(),
            "rotated audit log must be a regular file",
        )?;
        rotated.push((timestamp, entry.path()));
    }
    rotated.sort_by_key(|(timestamp, _)| *timestamp);
    for pair in rotated.windows(2) {
        ensure(
            pair[0].0 != pair[1].0,
            "duplicate rotated audit log timestamp",
        )?;
    }
    let mut family: Vec<PathBuf> = rotated.into_iter().map(|(_, path)| path).collect();
    match std::fs::symlink_metadata(&active) {
        Ok(metadata) => {
            ensure(metadata.is_file(), "audit log must be a regular file")?;
            family.push(active);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(family)
}

fn copy_audit_log_family(source: &Path, destination: &Path) -> Result<()> {
    let destination_parent = destination
        .parent()
        .ok_or("audit log destination parent is missing")?;
    for old in audit_log_family(source)? {
        let name = old.file_name().ok_or("audit log filename is missing")?;
        copy_file_verified(&old, &destination_parent.join(name))?;
    }
    Ok(())
}

pub(super) fn verify_audit_log_family(data_path: &Path) -> Result<()> {
    verify_audit_log_paths(audit_log_family(data_path)?)
}

fn verify_audit_log_paths(family: Vec<PathBuf>) -> Result<()> {
    let mut previous = None;
    let mut has_events = false;
    for path in family {
        let input = File::open(&path)?;
        if path
            .extension()
            .is_some_and(|extension| extension == f::layout::AUDIT_LOG_ROTATED_COMPRESSED_EXTENSION)
        {
            let decoder = zstd::stream::read::Decoder::new(input)?;
            (previous, has_events) = verify_audit_log_chain(decoder, previous, has_events)?;
        } else {
            (previous, has_events) = verify_audit_log_chain(input, previous, has_events)?;
        }
    }
    Ok(())
}

fn verify_audit_log_chain(
    input: impl Read,
    mut previous: Option<String>,
    mut has_events: bool,
) -> Result<(Option<String>, bool)> {
    const MAX_EVENT_BYTES: usize = 1024 * 1024;
    let mut reader = BufReader::new(input);
    let mut line = Vec::new();
    loop {
        line.clear();
        loop {
            let buffer = reader.fill_buf()?;
            if buffer.is_empty() {
                if line.is_empty() {
                    return Ok((previous, has_events));
                }
                break;
            }
            let count = buffer
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(buffer.len(), |position| position + 1);
            ensure(
                line.len().saturating_add(count) <= MAX_EVENT_BYTES,
                "audit log event exceeds recovery verification budget",
            )?;
            line.extend_from_slice(&buffer[..count]);
            let ended = buffer[count - 1] == b'\n';
            reader.consume(count);
            if ended {
                break;
            }
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        }
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        ensure(!line.is_empty(), "audit log contains an empty event")?;
        let value: crate::serde_json::Value = crate::serde_json::from_slice(&line)?;
        ensure(
            value.as_object().is_some(),
            "audit log event must be a JSON object",
        )?;
        let declared = match value.get("prev_hash") {
            Some(value) => Some(
                value
                    .as_str()
                    .ok_or("audit log prev_hash must be a string")?,
            ),
            None => None,
        };
        if has_events {
            ensure(
                declared == previous.as_deref(),
                "audit log hash chain verification failed",
            )?;
        } else if let Some(anchor) = declared {
            ensure(
                anchor.len() == 64 && anchor.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "audit log initial prev_hash is invalid",
            )?;
        }
        previous = Some(crate::utils::to_hex(&crate::crypto::sha256(&line)));
        has_events = true;
    }
}

fn copy_directory(source: &Path, destination: &Path, depth: usize) -> Result<()> {
    ensure(depth < 32, "operational directory nesting exceeds limit")?;
    ensure(
        std::fs::symlink_metadata(source)?.is_dir(),
        "operational directory must not be a symlink",
    )?;
    std::fs::create_dir(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let output = destination.join(entry.file_name());
        if kind.is_dir() {
            copy_directory(&entry.path(), &output, depth + 1)?;
        } else {
            ensure(
                kind.is_file(),
                "operational directory contains a symlink or special file",
            )?;
            let mut input = File::open(entry.path())?;
            let mut target = create_new(&output)?;
            std::io::copy(&mut input, &mut target)?;
            target.sync_all()?;
            verify_file_copy(&entry.path(), &output)?;
        }
    }
    sync_directory(destination)
}
/// How a top-level support entry written by a running server is carried over.
enum ServerSupportEntry {
    /// Scratch files are process-private and never copied.
    Scratch,
    /// The server audit log: verified as one hash chain, then copied.
    Logs,
}

fn server_support_entry(entry: &std::fs::DirEntry) -> Result<Option<ServerSupportEntry>> {
    if !entry.file_type()?.is_dir() {
        return Ok(None);
    }
    let name = entry.file_name();
    if name == reddb_file::host::SCRATCH_DIR_NAME {
        return Ok(Some(ServerSupportEntry::Scratch));
    }
    let logs = f::layout::audit_log_path_in(Path::new(""));
    if logs.parent().is_some_and(|logs| logs.as_os_str() == name) {
        return Ok(Some(ServerSupportEntry::Logs));
    }
    Ok(None)
}

/// The audit family inside `<support>/logs`, verified end to end. Any other
/// file there needs its own qualification.
fn verified_support_audit_logs(logs: &Path) -> Result<Vec<PathBuf>> {
    let support = logs.parent().ok_or("support logs parent is missing")?;
    let active = f::layout::audit_log_path_in(support);
    let family = audit_log_family_at(active)?;
    for entry in std::fs::read_dir(logs)? {
        let entry = entry?;
        ensure(
            family.contains(&entry.path()),
            "support logs hold a file other than the audit log",
        )?;
    }
    verify_audit_log_paths(family.clone())?;
    Ok(family)
}

fn copy_support_audit_logs(logs: &Path, destination: &Path) -> Result<()> {
    let family = verified_support_audit_logs(logs)?;
    reddb_file::host::create_private_dir(destination)?;
    for old in family {
        let name = old.file_name().ok_or("audit log filename is missing")?;
        copy_file_verified(&old, &destination.join(name))?;
    }
    sync_directory(destination)
}

/// Copy a recovery support tree, leaving out the scratch directory.
fn copy_recovery_support(source: &Path, destination: &Path) -> Result<()> {
    std::fs::create_dir(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        match server_support_entry(&entry)? {
            Some(ServerSupportEntry::Scratch) => {}
            Some(ServerSupportEntry::Logs) => {
                copy_support_audit_logs(&entry.path(), &destination.join(entry.file_name()))?
            }
            None => copy_directory(&entry.path(), &destination.join(entry.file_name()), 1)?,
        }
    }
    sync_directory(destination)
}

fn validate_compaction_support(path: &Path, depth: usize, snapshots: bool) -> Result<()> {
    ensure(depth < 32, "support directory nesting exceeds limit")?;
    ensure(
        std::fs::symlink_metadata(path)?.is_dir(),
        "support directory must not be a symlink",
    )?;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if depth == 0 {
            match server_support_entry(&entry)? {
                Some(ServerSupportEntry::Scratch) => continue,
                Some(ServerSupportEntry::Logs) => {
                    verified_support_audit_logs(&entry.path())?;
                    continue;
                }
                None => {}
            }
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            validate_compaction_support(
                &entry.path(),
                depth + 1,
                depth == 0 && entry.file_name() == "snapshots",
            )?;
        } else {
            ensure(
                snapshots
                    && kind.is_file()
                    && entry.path().extension().is_some_and(|ext| ext == "tv"),
                "non-empty support layout requires separate compaction qualification",
            )?;
        }
    }
    Ok(())
}
fn copy_compaction_support(
    source: &Path,
    destination: &Path,
    depth: usize,
    snapshots: bool,
) -> Result<()> {
    ensure(depth < 32, "support directory nesting exceeds limit")?;
    ensure(
        std::fs::symlink_metadata(source)?.is_dir(),
        "support directory must not be a symlink",
    )?;
    std::fs::create_dir(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        if depth == 0 {
            match server_support_entry(&entry)? {
                Some(ServerSupportEntry::Scratch) => continue,
                Some(ServerSupportEntry::Logs) => {
                    copy_support_audit_logs(&entry.path(), &destination.join(entry.file_name()))?;
                    continue;
                }
                None => {}
            }
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy_compaction_support(
                &entry.path(),
                &destination.join(entry.file_name()),
                depth + 1,
                depth == 0 && entry.file_name() == "snapshots",
            )?;
        } else {
            // Turbo snapshots are derived caches. Omitting them prevents a
            // stale snapshot from hiding entities copied into the new store.
            ensure(
                snapshots
                    && kind.is_file()
                    && entry.path().extension().is_some_and(|ext| ext == "tv"),
                "non-empty support layout requires separate compaction qualification",
            )?;
        }
    }
    sync_directory(destination)
}
fn validate_recovery_support(path: &Path, depth: usize, snapshots: bool) -> Result<()> {
    ensure(depth < 32, "support directory nesting exceeds limit")?;
    ensure(
        std::fs::symlink_metadata(path)?.is_dir(),
        "support directory must not be a symlink",
    )?;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if depth == 0 {
            match server_support_entry(&entry)? {
                Some(ServerSupportEntry::Scratch) => continue,
                Some(ServerSupportEntry::Logs) => {
                    verified_support_audit_logs(&entry.path())?;
                    continue;
                }
                None => {}
            }
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            validate_recovery_support(
                &entry.path(),
                depth + 1,
                depth == 0 && entry.file_name() == "snapshots",
            )?;
        } else {
            ensure(
                snapshots
                    && kind.is_file()
                    && entry.path().extension().is_some_and(|ext| ext == "tv"),
                "unsupported recovery support file",
            )?;
        }
    }
    Ok(())
}

fn verify_file_copy(source: &Path, destination: &Path) -> Result<()> {
    ensure(
        hash_reader(&mut File::open(source)?)? == hash_reader(&mut File::open(destination)?)?,
        "sidecar failed complete readback parity",
    )
}
fn hash_reader(input: &mut impl Read) -> Result<blake3::Hash> {
    let mut hash = blake3::Hasher::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = input.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(hash.finalize())
}
fn allocated_bytes(path: &Path) -> Result<Option<u64>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(Some(
            std::fs::metadata(path)?
                .blocks()
                .checked_mul(512)
                .ok_or("allocated byte count overflow")?,
        ))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(None)
    }
}
fn create_new(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}
fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = create_new(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
fn sync_directory(_path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(_path)?.sync_all()?;
    Ok(())
}
fn ensure(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::new(std::io::ErrorKind::InvalidData, message).into())
    }
}
fn number(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or("truncated native integer")?
            .try_into()?,
    ))
}
