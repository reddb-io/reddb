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
        self.try_excluded_graph_ids(pending_versions, excluded_xids, false)
            .expect("resident projection does not read pages")
    }

    fn try_excluded_graph_ids(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
        include_backing: bool,
    ) -> Result<HashSet<EntityId>, StoreError> {
        let mut hidden = HashSet::new();
        if pending_versions.is_empty() && excluded_xids.is_empty() {
            return Ok(hidden);
        }
        for manager in self.collections.read().values() {
            let mut visit = |entity: &UnifiedEntity| {
                if matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_))
                    && (pending_versions.contains(&entity.id)
                        || excluded_xids.contains(&entity.xmin))
                {
                    hidden.insert(entity.id);
                }
                true
            };
            if include_backing && manager.has_backing() {
                manager.try_for_each_physical_with_metadata(|entity, _| visit(entity))?;
            } else {
                manager.for_each_entity(visit);
            }
        }
        Ok(hidden)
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
                let source = EntityId::new(cross_ref.source_id);
                let target = EntityId::new(cross_ref.target_id);
                let kind = RefType::from_byte(cross_ref.ref_type);
                let target_collection =
                    super::system_collection_names::canonical_or_self(&cross_ref.target_collection);
                // The dump also lists references stored on individual entities. Only skip
                // replay when restoring that same source has already indexed this link.
                let source_collection = match self.store.get_any(source) {
                    Some((name, entity)) => {
                        if self.auto_index_refs
                            && !target_collection.is_empty()
                            && entity.cross_refs().iter().any(|link| {
                                link.source == source
                                    && link.target == target
                                    && link.ref_type == kind
                                    && link.target_collection == target_collection
                            })
                        {
                            return Ok(());
                        }
                        name
                    }
                    None => target_collection.to_owned(),
                };
                let _ = self.store.add_cross_ref_in_memory(
                    &source_collection,
                    source,
                    target_collection,
                    target,
                    kind,
                    1.0,
                    self.max_cross_refs,
                    |_| Ok(()),
                );
                Ok(())
            }

            fn auxiliary(&mut self, bytes: &[u8]) -> Result<(), String> {
                let bytes = crate::catalog::codec::canonicalize_snapshot_contracts(bytes)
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
        store.foreign_keys_required.store(
            version == reddb_file::native_store::FOREIGN_KEY_SNAPSHOT_VERSION,
            std::sync::atomic::Ordering::Release,
        );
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
            self.index_entity_refs(&entity, collection, true)?;
        }
        let graph_label = match &entity.kind {
            EntityKind::GraphNode(node) => Some(node.label.clone()),
            _ => None,
        };
        let id = manager.restore_private_snapshot_entity(entity)?;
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
    pub fn snapshot_bytes(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
        before_footer: impl FnOnce(),
    ) -> Vec<u8> {
        self.snapshot_bytes_with_compression(
            pending_versions,
            excluded_xids,
            |_| None,
            before_footer,
        )
    }

    /// Resolve optional compression once per collection, before scanning rows.
    #[allow(clippy::cast_possible_truncation)] // Preserve native count encoding.
    pub fn snapshot_bytes_with_compression(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
        select: impl Fn(&str) -> Option<super::metadata_codec::DenseCheckpointRows>,
        before_footer: impl FnOnce(),
    ) -> Vec<u8> {
        self.try_snapshot_bytes_with_compression(
            pending_versions,
            excluded_xids,
            select,
            before_footer,
        )
        .expect("resident snapshots have no fallible page reads")
    }

    /// Hosts with disk-backed collections must propagate read errors before
    /// publishing the snapshot or changing its advertised format.
    #[allow(clippy::cast_possible_truncation)]
    pub fn try_snapshot_bytes_with_compression(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
        select: impl Fn(&str) -> Option<super::metadata_codec::DenseCheckpointRows>,
        before_footer: impl FnOnce(),
    ) -> Result<Vec<u8>, StoreError> {
        self.try_snapshot_bytes_with_aux(
            pending_versions,
            excluded_xids,
            select,
            None,
            before_footer,
        )
    }

    /// Include optional snapshot-only metadata without mutating the live WAL catalog.
    #[allow(clippy::cast_possible_truncation)]
    pub fn try_snapshot_bytes_with_aux(
        &self,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
        select: impl Fn(&str) -> Option<super::metadata_codec::DenseCheckpointRows>,
        auxiliary: Option<&[u8]>,
        before_footer: impl FnOnce(),
    ) -> Result<Vec<u8>, StoreError> {
        let mut buf = Vec::new();
        let hidden_graph_ids =
            self.try_excluded_graph_ids(pending_versions, excluded_xids, true)?;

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
        let mut ordered: Vec<_> = collections.iter().collect();
        ordered.sort_unstable_by_key(|(name, _)| *name);
        for (name, manager) in ordered {
            let name = super::system_collection_names::canonical_or_self(name);
            let signature = manager.verified_uuid();
            let dense_rows = select(name);
            // Keep the first-use dictionary and record order stable across reconstruction.
            let mut names = reddb_file::native_store::SnapshotNamesWriter::default();
            let schema = manager.column_schema();
            let mut records = Vec::new();
            let mut count = 0u32;
            manager.try_for_each_physical_with_metadata(|entity, metadata| {
                if pending_versions.contains(&entity.id) || excluded_xids.contains(&entity.xmin) {
                    return true;
                }
                let mut entity = std::borrow::Cow::Borrowed(entity);
                if let Some(schema) = &schema {
                    if entity
                        .data
                        .as_row()
                        .is_some_and(|r| r.named.is_none() && r.schema.is_none())
                    {
                        if let EntityData::Row(row) = &mut entity.to_mut().data {
                            row.schema = Some(schema.clone());
                        }
                    }
                }
                if !excluded_xids.is_empty() {
                    entity
                        .to_mut()
                        .retain_branch_deletions(|xid| !excluded_xids.contains(&xid));
                    if excluded_xids.contains(&entity.xmax) {
                        entity.to_mut().xmax = 0;
                    }
                }
                if entity.cross_refs().iter().any(|r| {
                    hidden_graph_ids.contains(&r.source) || hidden_graph_ids.contains(&r.target)
                }) {
                    entity.to_mut().cross_refs_mut().retain(|r| {
                        !hidden_graph_ids.contains(&r.source)
                            && !hidden_graph_ids.contains(&r.target)
                    });
                }
                let record = super::metadata_codec::serialize_paged_entity_record_with_compression(
                    &entity,
                    metadata.as_ref(),
                    fv,
                    dense_rows.as_ref().and_then(|select| select(&entity)),
                );
                compact = compact
                    || record.starts_with(b"RER2")
                    || super::entity_codec::required_file_capabilities(&entity)
                        & reddb_file::FILE_CAPABILITY_COMPACT_VALUES
                        != 0;
                names.write_record(&mut records, &record);
                count += 1;
                true
            })?;
            reddb_file::encode_native_dump_collection_header(&mut buf, name, count);
            buf.extend_from_slice(&records);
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

        let mut ordered_refs: Vec<_> = cross_refs.iter().collect();
        ordered_refs.sort_unstable_by_key(|(source, _)| source.raw());
        for (source_id, refs) in ordered_refs {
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
            reddb_file::encode_native_dump_entity_record(&mut buf, auxiliary.unwrap_or(&aux));
        }

        reddb_file::native_resume::encode_verified_uuid_tables(&mut buf, &verified);
        before_footer();

        let envelope = if self
            .foreign_keys_required
            .load(std::sync::atomic::Ordering::Acquire)
        {
            reddb_file::native_store::FOREIGN_KEY_SNAPSHOT_VERSION
        } else if compact {
            reddb_file::native_store::COMPACT_SNAPSHOT_VERSION
        } else {
            fv
        };
        buf[..8].copy_from_slice(&reddb_file::encode_native_store_header(envelope));
        let mut buf = reddb_file::compress_native_store_snapshot_if_smaller(buf, envelope);
        reddb_file::append_native_store_crc32_footer(&mut buf);
        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::Value;

    #[test]
    fn restore_merges_inline_and_trailing_references_without_duplicating_reverse_links() {
        use super::super::entity::CrossRef;

        let store = ResidentStore::new();
        let config = ManagerConfig::default();
        let source = EntityId::new(1);
        let target = EntityId::new(2);
        let mut row = UnifiedEntity::table_row(source, "routes", 1, vec![]);
        for name in ["a", "b"] {
            store
                .get_or_create_collection(name, &config)
                .insert(UnifiedEntity::table_row(target, name, 1, vec![]))
                .expect("target");
            row.add_cross_ref(CrossRef::new(source, target, name, RefType::RelatedTo));
        }
        store
            .get_or_create_collection("routes", &config)
            .insert(row)
            .expect("source");
        store.cross_refs.write().insert(
            source,
            vec![
                (target, RefType::RelatedTo, "a".to_owned()),
                (target, RefType::RelatedTo, "b".to_owned()),
                (target, RefType::Mentions, "a".to_owned()),
            ],
        );
        let bytes = store.snapshot_bytes(&HashSet::new(), &HashSet::new(), || {});
        for auto_index in [true, false] {
            let (restored, _) = ResidentStore::from_snapshot(&bytes, &config, auto_index, 8)
                .expect("restore snapshot");
            assert_eq!(restored.get_refs_from(source), store.get_refs_from(source));
            assert_eq!(
                restored.get_refs_to(target),
                vec![
                    (source, RefType::RelatedTo, "routes".to_owned()),
                    (source, RefType::Mentions, "routes".to_owned()),
                ]
            );
        }
    }

    #[test]
    fn snapshot_is_stable_after_restoring_collections_and_sealed_rows() {
        let store = ResidentStore::new();
        let config = ManagerConfig::default();
        for (name, ids) in [("z", [6, 2, 4]), ("a", [5, 1, 3])] {
            let manager = store.get_or_create_collection(name, &config);
            for id in ids {
                let mut e =
                    UnifiedEntity::table_row(EntityId::new(id), name, id, vec![Value::Integer(7)]);
                e.ensure_table_logical_id();
                manager.insert(e).expect("insert");
            }
        }
        for id in [6, 2, 4] {
            store
                .add_cross_ref_in_memory(
                    "z",
                    EntityId::new(id),
                    "a",
                    EntityId::new(1),
                    RefType::RelatedTo,
                    1.0,
                    8,
                    |_| Ok(()),
                )
                .expect("cross-reference");
        }
        let encode = |s: &ResidentStore| s.snapshot_bytes(&HashSet::new(), &HashSet::new(), || {});
        let recover = |b: &[u8]| {
            ResidentStore::from_snapshot(b, &config, true, 8)
                .expect("restore")
                .0
        };
        store
            .get_collection("z")
            .expect("collection")
            .seal_current()
            .expect("seal");
        let canonical = encode(&store);
        for _ in 0..3 {
            let restored = recover(&canonical);
            assert_eq!(restored.cross_refs.read().len(), 3);
            assert_eq!(encode(&restored), canonical);
        }
    }
}
