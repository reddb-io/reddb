//! Private resident reconstruction using the canonical native snapshot semantics.
#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use super::entity::{EntityData, EntityId, EntityKind, RefType, UnifiedEntity};
use super::error::StoreError;
use super::manager::{ManagerConfig, SegmentManager};
use super::metadata::Metadata;
use super::resident_store::ResidentStore;
use super::snapshot::{visit_snapshot, SnapshotVisitor};
use std::collections::{HashMap, HashSet};

impl ResidentStore {
    /// Graph records hidden by a checkpoint projection cannot be referenced
    /// by another persisted entity or by the persisted cross-reference index.
    pub fn snapshot_excluded_graph_ids(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
    ) -> HashSet<EntityId> {
        let mut hidden = HashSet::new();
        if pending_versions.is_empty() && excluded_xids.is_empty() {
            return hidden;
        }
        for manager in self.collections.read().values() {
            manager.for_each_entity(|entity| {
                if matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_))
                    && (pending_versions.contains(&entity.id)
                        || excluded_xids.contains(&entity.xmin))
                {
                    hidden.insert(entity.id);
                }
                true
            });
        }
        hidden
    }

    /// Return a complete recovery target only after decoding succeeds. Hosts
    /// retain format upgrades, writer fencing and durable publication policy.
    pub fn from_snapshot(
        bytes: &[u8],
        manager_config: &ManagerConfig,
        auto_index_refs: bool,
        max_cross_refs: usize,
    ) -> Result<(Self, u32), String> {
        struct Restore<'a> {
            store: &'a ResidentStore,
            manager_config: &'a ManagerConfig,
            auto_index_refs: bool,
            max_cross_refs: usize,
            source_names: HashMap<String, (String, bool)>,
            manager: Option<std::sync::Arc<SegmentManager>>,
        }
        impl SnapshotVisitor for Restore<'_> {
            fn collection(&mut self, name: &str) -> Result<(), String> {
                self.collection_with_count(name, 1)
            }

            fn collection_with_count(
                &mut self,
                name: &str,
                entity_count: u32,
            ) -> Result<(), String> {
                let canonical = super::system_collection_names::canonical_or_self(name);
                if let Some((previous, populated)) = self.source_names.get_mut(canonical) {
                    if previous != name && *populated && entity_count > 0 {
                        return Err(format!(
                            "snapshot contains both populated system collection aliases '{previous}' and '{name}'"
                        ));
                    }
                    if entity_count > 0 {
                        *previous = name.to_owned();
                        *populated = true;
                    }
                } else {
                    self.source_names
                        .insert(canonical.to_owned(), (name.to_owned(), entity_count > 0));
                }
                self.manager = Some(
                    self.store
                        .get_or_create_collection(canonical, self.manager_config),
                );
                Ok(())
            }

            fn entity(
                &mut self,
                _collection: &str,
                entity: UnifiedEntity,
                metadata: Option<Metadata>,
            ) -> Result<(), String> {
                let manager = self
                    .manager
                    .as_ref()
                    .expect("collection header precedes entities");
                let id = entity.id;
                self.store
                    .restore_snapshot_entity(manager, entity, self.auto_index_refs)
                    .map_err(|err| err.to_string())?;
                if let Some(metadata) = metadata {
                    let _ = manager.set_metadata(id, metadata);
                }
                Ok(())
            }

            fn verified_uuid_table(&mut self, name: &str, signature: [u8; 32]) {
                if let Some(manager) = self.store.get_collection(name) {
                    manager.remember_verified_uuid(signature);
                }
            }

            fn cross_ref(
                &mut self,
                cross_ref: reddb_file::NativeDumpCrossRef,
            ) -> Result<(), String> {
                let source_collection = self
                    .store
                    .get_any(EntityId::new(cross_ref.source_id))
                    .map(|(name, _)| name)
                    .unwrap_or_else(|| {
                        super::system_collection_names::canonical_owned(
                            cross_ref.target_collection.clone(),
                        )
                    });
                let target_collection =
                    super::system_collection_names::canonical_or_self(&cross_ref.target_collection);
                let _ = self.store.add_cross_ref_in_memory(
                    &source_collection,
                    EntityId::new(cross_ref.source_id),
                    target_collection,
                    EntityId::new(cross_ref.target_id),
                    RefType::from_byte(cross_ref.ref_type),
                    1.0,
                    self.max_cross_refs,
                    |_| Ok(()),
                );
                Ok(())
            }

            fn auxiliary(&mut self, bytes: &[u8]) -> Result<(), String> {
                let bytes = crate::catalog::codec::canonicalize_collection_contract_blob(bytes)
                    .map_err(|err| err.to_string())?;
                self.store.set_aux_metadata(bytes);
                Ok(())
            }
        }

        let store = Self::new();
        let version = visit_snapshot(
            bytes,
            &mut Restore {
                store: &store,
                manager_config,
                auto_index_refs,
                max_cross_refs,
                source_names: HashMap::new(),
                manager: None,
            },
        )?;
        Ok((store, version))
    }

    /// Load a persisted image and rebuild its derived indexes, retaining the
    /// stored sequence instead of assigning one from snapshot iteration order.
    fn restore_snapshot_entity(
        &self,
        manager: &SegmentManager,
        mut entity: UnifiedEntity,
        auto_index_refs: bool,
    ) -> Result<EntityId, StoreError> {
        let collection = manager.collection();
        entity.canonicalize_system_collection_names();
        if entity.id.raw() == 0 {
            entity.id = self.next_entity_id();
        } else {
            self.register_entity_id(entity.id);
        }
        if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        entity.ensure_table_logical_id();
        self.context_index.index_entity(collection, &entity);
        if auto_index_refs {
            self.index_cross_refs(&entity, collection)?;
        }
        let graph_label = match &entity.kind {
            EntityKind::GraphNode(node) => Some(node.label.clone()),
            _ => None,
        };
        let id = manager.restore_snapshot_entity(entity)?;
        if let Some(label) = graph_label {
            self.update_graph_label_index(collection, &label, id);
        }
        Ok(id)
    }
}

impl ResidentStore {
    /// Serialize the native committed snapshot projection. The host holds its
    /// publication fence and supplies pending/aborted xid exclusions. The
    /// format-publication hook retains the native position before the footer,
    /// while collection/reference read guards still protect the captured image.
    #[allow(clippy::cast_possible_truncation)] // Preserve native count encoding.
    pub fn snapshot_bytes(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
        before_footer: impl FnOnce(),
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        let hidden_graph_ids = self.snapshot_excluded_graph_ids(pending_versions, excluded_xids);

        // Version 9 includes explicit table-row logical identity plus MVCC
        // xmin/xmax alongside the V7 metadata envelope.
        buf.extend_from_slice(&reddb_file::encode_native_store_header(
            reddb_file::STORE_VERSION_CURRENT,
        ));

        // Get all collections
        let collections = self.collections.read();
        reddb_file::encode_native_dump_count(&mut buf, collections.len() as u32);

        let fv = reddb_file::STORE_VERSION_CURRENT;
        let mut compact = false;
        let mut verified = std::collections::BTreeMap::new();
        for (name, manager) in collections.iter() {
            let name = super::system_collection_names::canonical_or_self(name);
            let signature = manager.verified_uuid();
            // Get all entities from this collection
            let entities = manager.query_all(|entity| {
                if pending_versions.contains(&entity.id) {
                    return false;
                }
                !excluded_xids.contains(&entity.xmin)
            });
            reddb_file::encode_native_dump_collection_header(&mut buf, name, entities.len() as u32);

            // V7+: serialize entity+metadata as a length-prefixed record.
            // Each record: [u32 len][serialize_entity_record bytes]
            let mut names = reddb_file::native_store::SnapshotNamesWriter::default();
            for mut entity in entities {
                entity.retain_branch_deletions(|xid| !excluded_xids.contains(&xid));
                // Unfinished and rolled-back deletions cannot become committed
                // tombstones when recovery reconstructs the xid floor.
                if excluded_xids.contains(&entity.xmax) {
                    entity.xmax = 0;
                }
                if entity.cross_refs().iter().any(|reference| {
                    hidden_graph_ids.contains(&reference.source)
                        || hidden_graph_ids.contains(&reference.target)
                }) {
                    entity.cross_refs_mut().retain(|reference| {
                        !hidden_graph_ids.contains(&reference.source)
                            && !hidden_graph_ids.contains(&reference.target)
                    });
                }
                let metadata = manager.get_metadata(entity.id);
                compact = compact
                    || super::entity_codec::required_file_capabilities(&entity)
                        & reddb_file::FILE_CAPABILITY_COMPACT_VALUES
                        != 0;
                let record = super::metadata_codec::serialize_paged_entity_record(
                    &entity,
                    metadata.as_ref(),
                    fv,
                );
                names.write_record(&mut buf, &record);
            }
            if let Some(signature) = signature {
                if manager.verified_uuid() == Some(signature) {
                    verified.insert(name.to_owned(), signature);
                }
            }
        }

        // Write cross-references
        let cross_refs = self.cross_refs.read();
        let total_refs: usize = cross_refs
            .iter()
            .map(|(source, refs)| {
                if hidden_graph_ids.contains(source) {
                    0
                } else {
                    refs.iter()
                        .filter(|(target, _, _)| !hidden_graph_ids.contains(target))
                        .count()
                }
            })
            .sum();
        reddb_file::encode_native_dump_count(&mut buf, total_refs as u32);

        for (source_id, refs) in cross_refs.iter() {
            if hidden_graph_ids.contains(source_id) {
                continue;
            }
            for (target_id, ref_type, collection) in refs {
                if hidden_graph_ids.contains(target_id) {
                    continue;
                }
                reddb_file::encode_native_dump_cross_ref(
                    &mut buf,
                    source_id.raw(),
                    target_id.raw(),
                    ref_type.to_byte(),
                    super::system_collection_names::canonical_or_self(collection),
                );
            }
        }

        // V10+: trailing opaque auxiliary-metadata blob (collection contracts
        // for the single-file artifact). Always written — empty when unused —
        // so the read side can unconditionally expect it for V10 dumps.
        {
            let aux = self.aux_metadata.read();
            reddb_file::encode_native_dump_entity_record(&mut buf, &aux);
        }

        reddb_file::native_resume::encode_verified_uuid_tables(&mut buf, &verified);
        before_footer();

        if compact {
            buf[..8].copy_from_slice(&reddb_file::encode_native_store_header(
                reddb_file::native_store::COMPACT_SNAPSHOT_VERSION,
            ));
        }
        reddb_file::append_native_store_crc32_footer(&mut buf);
        buf
    }
}
