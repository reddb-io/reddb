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

    /// The collections with a record this projection persists that references
    /// one of the `hidden` graph records it does not: the only collections
    /// whose references it has to filter.
    pub fn collections_referencing_excluded(
        &self,
        hidden: &HashSet<EntityId>,
        pending_versions: &HashSet<EntityId>,
        excluded_xids: &HashSet<u64>,
    ) -> HashSet<String> {
        let mut referencing = HashSet::new();
        if hidden.is_empty() {
            return referencing;
        }
        for (name, manager) in self.collections.read().iter() {
            let mut found = false;
            manager.for_each_entity(|entity| {
                found = entity.cross_refs().iter().any(|reference| {
                    hidden.contains(&reference.source) || hidden.contains(&reference.target)
                }) && !pending_versions.contains(&entity.id)
                    && !excluded_xids.contains(&entity.xmin);
                !found
            });
            if found {
                referencing.insert(name.clone());
            }
        }
        referencing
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
                // Checkpoints ask with the writers held, and any open
                // transaction gets here: do not visit every row of every table.
                manager.for_each_entity_near_graph(visit);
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
            pending_entities: Vec<UnifiedEntity>,
            pending_metadatas: Vec<(EntityId, Metadata)>,
            pending_graph_labels: Vec<(String, EntityId)>,
            max_raw_id: u64,
            max_seq_id: u64,
        }
        impl Restore<'_> {
            fn flush_current_collection(&mut self) -> Result<(), String> {
                let Some(manager) = self.manager.as_ref() else {
                    return Ok(());
                };
                if self.pending_entities.is_empty() {
                    return Ok(());
                }
                let entities = std::mem::take(&mut self.pending_entities);
                let metadatas = std::mem::take(&mut self.pending_metadatas);
                let graph_labels = std::mem::take(&mut self.pending_graph_labels);
                let collection = manager.collection();
                if self.max_seq_id > 0 {
                    let seq_next = self
                        .max_seq_id
                        .saturating_add(1)
                        .min(ResidentStore::CLUSTER_SEQ_MASK);
                    self.store
                        .cluster_seq_high_water
                        .fetch_max(seq_next, std::sync::atomic::Ordering::SeqCst);
                }
                if self.max_raw_id > 0 {
                    self.store.next_entity_id.fetch_max(
                        self.max_raw_id.saturating_add(1),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                }
                self.max_raw_id = 0;
                self.max_seq_id = 0;
                if self.store.context_index.is_collection_enabled(collection) {
                    self.store
                        .context_index
                        .index_entities(collection, entities.iter());
                }
                manager
                    .restore_private_snapshot_batch(entities, metadatas)
                    .map_err(|err| err.to_string())?;
                if !graph_labels.is_empty() {
                    let mut idx = self.store.graph_label_index.write();
                    let ids = &mut idx.entry(collection.to_owned()).or_default().ids;
                    for (label, id) in graph_labels {
                        ids.entry(label).or_default().push(id);
                    }
                }
                Ok(())
            }
        }
        impl SnapshotVisitor for Restore<'_> {
            fn accepts_precompacted_rows(&self) -> bool {
                true
            }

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
                let reserve = usize::try_from(entity_count).unwrap_or(0);
                self.pending_entities.clear();
                self.pending_entities.reserve(reserve);
                self.pending_metadatas.clear();
                self.pending_graph_labels.clear();
                self.max_raw_id = 0;
                self.max_seq_id = 0;
                Ok(())
            }

            fn declared_schema(&mut self, _collection: &str, schema: std::sync::Arc<Vec<String>>) {
                if let Some(manager) = self.manager.as_ref() {
                    manager.set_column_schema_if_empty_arc(schema);
                }
            }

            fn entity(
                &mut self,
                _collection: &str,
                mut entity: UnifiedEntity,
                metadata: Option<Metadata>,
            ) -> Result<(), String> {
                let manager = self
                    .manager
                    .as_ref()
                    .expect("collection header precedes entities");
                let collection = manager.collection();
                let needs_canonical = !matches!(&entity.kind, EntityKind::TableRow { .. })
                    || !entity.cross_refs().is_empty();
                if needs_canonical {
                    entity.canonicalize_system_collection_names();
                }
                if entity.id.raw() == 0 {
                    entity.id = self.store.next_entity_id();
                } else {
                    let raw = entity.id.raw();
                    self.max_raw_id = self.max_raw_id.max(raw);
                    self.max_seq_id = self.max_seq_id.max(raw & ResidentStore::CLUSTER_SEQ_MASK);
                }
                if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
                    if *row_id == 0 {
                        *row_id = manager.next_row_id();
                    }
                }
                entity.ensure_table_logical_id();
                if self.auto_index_refs && !entity.cross_refs().is_empty() {
                    self.store
                        .index_entity_refs(&entity, collection, true)
                        .map_err(|err| err.to_string())?;
                }
                let id = entity.id;
                if let EntityKind::GraphNode(node) = &entity.kind {
                    self.pending_graph_labels.push((node.label.clone(), id));
                }
                self.pending_entities.push(entity);
                if let Some(metadata) = metadata {
                    self.pending_metadatas.push((id, metadata));
                }
                Ok(())
            }

            fn finish_collection(&mut self, _name: &str) -> Result<(), String> {
                self.flush_current_collection()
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
                self.store.restore_snapshot_cross_ref(
                    cross_ref,
                    self.auto_index_refs,
                    self.max_cross_refs,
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
                pending_entities: Vec::new(),
                pending_metadatas: Vec::new(),
                pending_graph_labels: Vec::new(),
                max_raw_id: 0,
                max_seq_id: 0,
            },
        )?;
        store.foreign_keys_required.store(
            version == reddb_file::native_store::FOREIGN_KEY_SNAPSHOT_VERSION,
            std::sync::atomic::Ordering::Release,
        );
        Ok((store, version))
    }

    fn restore_snapshot_cross_ref(
        &self,
        cross_ref: reddb_file::NativeDumpCrossRef,
        auto_index_refs: bool,
        max_cross_refs: usize,
    ) {
        let source = EntityId::new(cross_ref.source_id);
        let target = EntityId::new(cross_ref.target_id);
        let kind = RefType::from_byte(cross_ref.ref_type);
        let target_collection =
            super::system_collection_names::canonical_or_self(&cross_ref.target_collection);
        // The dump also lists references stored on individual entities. Only skip
        // replay when restoring that same source has already indexed this link.
        let source_collection = match self.get_any(source) {
            Some((name, entity)) => {
                if auto_index_refs
                    && !target_collection.is_empty()
                    && entity.cross_refs().iter().any(|link| {
                        link.source == source
                            && link.target == target
                            && link.ref_type == kind
                            && link.target_collection == target_collection
                    })
                {
                    return;
                }
                name
            }
            None => target_collection.to_owned(),
        };
        let _ = self.add_cross_ref_in_memory(
            &source_collection,
            source,
            target_collection,
            target,
            kind,
            1.0,
            max_cross_refs,
            |_| Ok(()),
        );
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
    fn hidden_graph_records_are_found_in_growing_and_sealed_segments_of_any_collection() {
        const OPEN: u64 = 77;
        let store = ResidentStore::new();
        let config = ManagerConfig::default();
        let node = |id, xmin| {
            let mut node =
                UnifiedEntity::graph_node(EntityId::new(id), "n", "Service", Default::default());
            node.xmin = xmin;
            node
        };
        let rows = store.get_or_create_collection("rows", &config);
        let mut row = UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![]);
        row.xmin = OPEN;
        rows.insert(row).expect("row");
        let graph = store.get_or_create_collection("graph", &config);
        graph.insert(node(2, OPEN)).expect("sealed node");
        graph.insert(node(3, 5)).expect("committed node");
        graph.seal_current().expect("seal");
        graph.insert(node(4, OPEN)).expect("growing node");
        // A collection may hold more than one model.
        rows.bulk_insert(vec![
            UnifiedEntity::table_row(EntityId::new(5), "rows", 5, vec![]),
            node(6, OPEN),
        ])
        .expect("mixed batch");

        let hidden = store.snapshot_excluded_graph_ids(&HashSet::new(), &HashSet::from([OPEN]));
        assert_eq!(hidden, [2, 4, 6].map(EntityId::new).into());
        let pending = HashSet::from([EntityId::new(3)]);
        let hidden = store.snapshot_excluded_graph_ids(&pending, &HashSet::new());
        assert_eq!(hidden, HashSet::from([EntityId::new(3)]));
    }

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

    #[test]
    fn b72c_snapshot_restore_aligns_declared_schema_preserves_xid_ttl_and_system_named_rows() {
        use crate::catalog::{CollectionContract, CollectionModel, DeclaredColumnContract};
        use crate::storage::entity::RowData;
        use crate::storage::metadata::MetadataValue;
        use std::sync::Arc;

        let store = ResidentStore::new();
        let config = ManagerConfig::default();

        // Non-alphabetical declared column order to verify direct columnar
        // decoding eliminates post-load permutation.
        let declared = Arc::new(vec![
            "z_id".to_owned(),
            "a_grp".to_owned(),
            "m_val".to_owned(),
            "b_note".to_owned(),
        ]);
        let bench = store.get_or_create_collection("bench", &config);
        bench.set_column_schema_if_empty((*declared).clone());

        // Gapped ascending IDs (1..=30, 60..=90) exercise multi-run flat adoption
        // plus high MVCC XIDs and per-entity TTL metadata.
        let ids: Vec<u64> = (1..=30).chain(60..=90).collect();
        for &id in &ids {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), "bench", id, vec![]);
            entity.data = EntityData::Row(RowData {
                columns: vec![
                    Value::Integer(id as i64),
                    Value::Integer((id % 5) as i64),
                    Value::Integer((id * 10) as i64),
                    Value::text(format!("note-{id}")),
                ],
                named: None,
                schema: Some(Arc::clone(&declared)),
            });
            entity.xmin = 10_000 + id;
            if id == 15 {
                entity.xmax = 77_777;
            }
            entity.ensure_table_logical_id();
            bench.insert(entity).expect("insert bench");
        }
        let mut ttl_meta = Metadata::new();
        ttl_meta.set("_expires_at", MetadataValue::Int(4_102_444_800_000));
        bench
            .set_metadata(EntityId::new(10), ttl_meta)
            .expect("ttl meta");

        // Internal `red.*` collection must retain `row.named.is_some()`.
        let sys = store.get_or_create_collection("red.config", &config);
        let mut cfg_named = HashMap::new();
        cfg_named.insert("key".to_owned(), Value::text("k1"));
        cfg_named.insert("value".to_owned(), Value::text("v1"));
        let mut cfg_entity = UnifiedEntity::table_row(EntityId::new(500), "red.config", 1, vec![]);
        cfg_entity.data = EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(cfg_named)),
            schema: None,
        });
        cfg_entity.ensure_table_logical_id();
        sys.insert(cfg_entity).expect("insert red.config");

        let contract = CollectionContract {
            name: "bench".to_owned(),
            description: None,
            description_generated: false,
            declared_model: CollectionModel::TABLE,
            schema_mode: crate::catalog::SchemaMode::Strict,
            origin: crate::catalog::ContractOrigin::Explicit,
            version: 1,
            created_at_unix_ms: 0,
            updated_at_unix_ms: 0,
            default_ttl_ms: None,
            vector_dimension: None,
            vector_metric: None,
            vector_index_strategy: reddb_types::catalog::VectorIndexStrategy::Standard,
            context_index_fields: Vec::new(),
            declared_columns: declared
                .iter()
                .map(|name| DeclaredColumnContract {
                    name: name.clone(),
                    description: None,
                    description_generated: false,
                    data_type: "INTEGER".to_owned(),
                    sql_type: None,
                    not_null: false,
                    default: None,
                    generated: None,
                    check: None,
                    masking: None,
                    compress: None,
                    unique: false,
                    primary_key: false,
                    enum_variants: Vec::new(),
                    array_element: None,
                    decimal_precision: None,
                })
                .collect(),
            table_def: None,
            timestamps_enabled: false,
            context_index_enabled: false,
            metrics_raw_retention_ms: None,
            pg_publications: Vec::new(),
            metrics_rollup_policies: Vec::new(),
            metrics_tenant_identity: None,
            metrics_namespace: None,
            append_only: false,
            subscriptions: Vec::new(),
            analytics_config: Vec::new(),
            session_key: None,
            session_gap_ms: None,
            retention_duration_ms: None,
            retention_column: None,
            analytical_storage: None,
            graph_contract: None,
            ai_policy: None,
            stream_config: None,
        };
        let aux = crate::catalog::codec::serialize_collection_contracts(&[contract]);
        store.set_aux_metadata(aux);

        let bytes = store.snapshot_bytes(&HashSet::new(), &HashSet::new(), || {});
        let (restored, _) =
            ResidentStore::from_snapshot(&bytes, &config, true, 16).expect("restore");

        let restored_bench = restored.get_collection("bench").expect("bench");
        assert_eq!(restored_bench.count(), ids.len());
        assert_eq!(restored_bench.resident_max_xid(), 77_777);
        assert_eq!(
            restored_bench.metadata_expiry_deadline(EntityId::new(10)),
            Some(4_102_444_800_000)
        );
        // Already aligned to declared column order -> O(1) 0-row compaction.
        assert_eq!(restored_bench.compact_recovered_rows(), 0);
        let col_schema = restored_bench.column_schema().expect("declared schema");
        assert_eq!(col_schema.as_slice(), declared.as_slice());
        for &id in &ids {
            let row_entity = restored_bench.get(EntityId::new(id)).expect("row");
            let row = row_entity.data.as_row().expect("row data");
            assert!(row.named.is_none());
            assert!(Arc::ptr_eq(
                row.schema.as_ref().expect("row schema"),
                &col_schema
            ));
            assert_eq!(row.columns[0], Value::Integer(id as i64));
            assert_eq!(row.columns[3], Value::text(format!("note-{id}")));
        }

        let restored_sys = restored.get_collection("red.config").expect("red.config");
        let sys_row = restored_sys.get(EntityId::new(500)).expect("sys row");
        assert!(
            sys_row.data.as_row().expect("row").named.is_some(),
            "internal red.* rows must preserve named map representation"
        );
        let restored_bytes = restored.snapshot_bytes(&HashSet::new(), &HashSet::new(), || {});
        let (restored2, _) =
            ResidentStore::from_snapshot(&restored_bytes, &config, true, 16).expect("restore 2");
        assert_eq!(
            restored2.snapshot_bytes(&HashSet::new(), &HashSet::new(), || {}),
            restored_bytes,
            "restored snapshot must be a byte-for-byte fixed point"
        );
    }

    #[test]
    fn b72c_snapshot_restore_rejects_corrupt_bytes_and_duplicate_entity_ids() {
        let store = ResidentStore::new();
        let config = ManagerConfig::default();
        let mgr = store.get_or_create_collection("items", &config);
        for id in 1..=4u64 {
            let mut e = UnifiedEntity::table_row(
                EntityId::new(id),
                "items",
                id,
                vec![Value::Integer(id as i64)],
            );
            e.ensure_table_logical_id();
            mgr.insert(e).expect("insert");
        }
        let mut corrupt = store.snapshot_bytes(&HashSet::new(), &HashSet::new(), || {});
        let flip_at = corrupt.len() / 2;
        corrupt[flip_at] ^= 0xFF;
        assert!(
            ResidentStore::from_snapshot(&corrupt, &config, true, 16).is_err(),
            "corrupted snapshot must fail validation"
        );

        // Duplicate EntityId inside a batch must be rejected by restore_private_snapshot_batch.
        let dup_mgr = SegmentManager::with_config("dups", config);
        let e1 = UnifiedEntity::table_row(EntityId::new(42), "dups", 1, vec![Value::Integer(1)]);
        let e2 = UnifiedEntity::table_row(EntityId::new(42), "dups", 2, vec![Value::Integer(2)]);
        assert!(
            dup_mgr
                .restore_private_snapshot_batch(vec![e1, e2], Vec::new())
                .is_err(),
            "duplicate entity ids in one snapshot batch must be rejected"
        );
    }
}
