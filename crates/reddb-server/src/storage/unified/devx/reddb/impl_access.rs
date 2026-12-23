use super::*;

impl RedDB {
    /// Access the quorum coordinator (Phase 2.6 PG parity).
    ///
    /// `None` when this instance is not a primary. Write paths call
    /// `quorum.wait_for_quorum(lsn)` after the primary WAL commit to
    /// block until the configured replica quorum has acked; `Async`
    /// mode (default) returns instantly so no behavioural change.
    pub fn quorum_coordinator(
        &self,
    ) -> Option<&Arc<crate::replication::quorum::QuorumCoordinator>> {
        self.quorum.as_ref()
    }

    /// Wait for the configured replica quorum on a given LSN.
    ///
    /// Convenience wrapper that returns `Ok(())` when:
    /// * there is no quorum coordinator (non-primary instance), OR
    /// * the coordinator is in `Async` mode (historical behaviour).
    ///
    /// Callers in the write path (INSERT/UPDATE/DELETE dispatch) invoke
    /// this after logging the commit record. Returning `Err` signals
    /// that replication did NOT reach quorum — the primary still has
    /// the record but the client ack should be deferred or rejected.
    pub fn wait_for_replication_quorum(
        &self,
        target_lsn: u64,
    ) -> Result<(), crate::replication::QuorumError> {
        match &self.quorum {
            Some(q) => q.wait_for_quorum(target_lsn),
            None => Ok(()),
        }
    }
}

impl RedDB {
    pub(crate) fn native_registry_summary_from_metadata(
        &self,
        metadata: &PhysicalMetadataFile,
        artifact_summaries: &[NativeVectorArtifactSummary],
        artifact_count: usize,
    ) -> NativeRegistrySummary {
        const SAMPLE_LIMIT: usize = 32;

        let collection_names: Vec<_> = metadata
            .catalog
            .stats_by_collection
            .keys()
            .take(SAMPLE_LIMIT)
            .cloned()
            .collect();
        let indexes: Vec<_> = metadata
            .indexes
            .iter()
            .take(SAMPLE_LIMIT)
            .map(|index| NativeRegistryIndexSummary {
                name: index.name.clone(),
                kind: index.kind.as_str().to_string(),
                collection: index.collection.clone(),
                enabled: index.enabled,
                entries: index.entries as u64,
                estimated_memory_bytes: index.estimated_memory_bytes,
                last_refresh_ms: index.last_refresh_ms,
                backend: index.backend.clone(),
            })
            .collect();
        let graph_projections: Vec<_> = metadata
            .graph_projections
            .iter()
            .take(SAMPLE_LIMIT)
            .map(|projection| NativeRegistryProjectionSummary {
                name: projection.name.clone(),
                source: projection.source.clone(),
                created_at_unix_ms: projection.created_at_unix_ms,
                updated_at_unix_ms: projection.updated_at_unix_ms,
                node_labels: projection.node_labels.clone(),
                node_types: projection.node_types.clone(),
                edge_labels: projection.edge_labels.clone(),
                last_materialized_sequence: projection.last_materialized_sequence,
            })
            .collect();
        let analytics_jobs = metadata
            .analytics_jobs
            .iter()
            .take(SAMPLE_LIMIT)
            .map(|job| NativeRegistryJobSummary {
                id: job.id.clone(),
                kind: job.kind.clone(),
                projection: job.projection.clone(),
                state: job.state.clone(),
                created_at_unix_ms: job.created_at_unix_ms,
                updated_at_unix_ms: job.updated_at_unix_ms,
                last_run_sequence: job.last_run_sequence,
                metadata: job.metadata.clone(),
            })
            .collect::<Vec<_>>();
        let vector_artifacts = artifact_summaries
            .iter()
            .take(SAMPLE_LIMIT)
            .cloned()
            .collect::<Vec<_>>();
        let vector_artifact_count = artifact_count as u32;

        NativeRegistrySummary {
            collection_count: metadata.catalog.total_collections as u32,
            index_count: metadata.indexes.len() as u32,
            graph_projection_count: metadata.graph_projections.len() as u32,
            analytics_job_count: metadata.analytics_jobs.len() as u32,
            vector_artifact_count,
            collections_complete: metadata.catalog.stats_by_collection.len() <= SAMPLE_LIMIT,
            indexes_complete: metadata.indexes.len() <= SAMPLE_LIMIT,
            graph_projections_complete: metadata.graph_projections.len() <= SAMPLE_LIMIT,
            analytics_jobs_complete: metadata.analytics_jobs.len() <= SAMPLE_LIMIT,
            vector_artifacts_complete: vector_artifact_count as usize <= SAMPLE_LIMIT,
            omitted_collection_count: metadata
                .catalog
                .stats_by_collection
                .len()
                .saturating_sub(collection_names.len())
                as u32,
            omitted_index_count: metadata.indexes.len().saturating_sub(indexes.len()) as u32,
            omitted_graph_projection_count: metadata
                .graph_projections
                .len()
                .saturating_sub(graph_projections.len())
                as u32,
            omitted_analytics_job_count: metadata
                .analytics_jobs
                .len()
                .saturating_sub(analytics_jobs.len())
                as u32,
            omitted_vector_artifact_count: vector_artifact_count
                .saturating_sub(vector_artifacts.len() as u32),
            collection_names,
            indexes,
            graph_projections,
            analytics_jobs,
            vector_artifacts,
        }
    }

    pub(crate) fn native_recovery_summary_from_metadata(
        metadata: &PhysicalMetadataFile,
    ) -> NativeRecoverySummary {
        const SAMPLE_LIMIT: usize = 16;

        let snapshots: Vec<_> = metadata
            .snapshots
            .iter()
            .rev()
            .take(SAMPLE_LIMIT)
            .map(|snapshot| NativeSnapshotSummary {
                snapshot_id: snapshot.snapshot_id,
                created_at_unix_ms: snapshot.created_at_unix_ms,
                superblock_sequence: snapshot.superblock_sequence,
                collection_count: snapshot.collection_count as u32,
                total_entities: snapshot.total_entities as u64,
            })
            .collect();
        let exports: Vec<_> = metadata
            .exports
            .iter()
            .rev()
            .take(SAMPLE_LIMIT)
            .map(|export| NativeExportSummary {
                name: export.name.clone(),
                created_at_unix_ms: export.created_at_unix_ms,
                snapshot_id: export.snapshot_id,
                superblock_sequence: export.superblock_sequence,
                collection_count: export.collection_count as u32,
                total_entities: export.total_entities as u64,
            })
            .collect();

        NativeRecoverySummary {
            snapshot_count: metadata.snapshots.len() as u32,
            export_count: metadata.exports.len() as u32,
            snapshots_complete: metadata.snapshots.len() <= SAMPLE_LIMIT,
            exports_complete: metadata.exports.len() <= SAMPLE_LIMIT,
            omitted_snapshot_count: metadata.snapshots.len().saturating_sub(snapshots.len()) as u32,
            omitted_export_count: metadata.exports.len().saturating_sub(exports.len()) as u32,
            snapshots,
            exports,
        }
    }

    pub(crate) fn native_catalog_summary_from_metadata(
        metadata: &PhysicalMetadataFile,
    ) -> NativeCatalogSummary {
        const SAMPLE_LIMIT: usize = 32;

        let collections: Vec<_> = metadata
            .catalog
            .stats_by_collection
            .iter()
            .take(SAMPLE_LIMIT)
            .map(|(name, stats)| NativeCatalogCollectionSummary {
                name: name.clone(),
                entities: stats.entities as u64,
                cross_refs: stats.cross_refs as u64,
                segments: stats.segments as u32,
            })
            .collect();

        NativeCatalogSummary {
            collection_count: metadata.catalog.total_collections as u32,
            total_entities: metadata.catalog.total_entities as u64,
            collections_complete: metadata.catalog.stats_by_collection.len() <= SAMPLE_LIMIT,
            omitted_collection_count: metadata
                .catalog
                .stats_by_collection
                .len()
                .saturating_sub(collections.len()) as u32,
            collections,
        }
    }

    pub(crate) fn native_metadata_state_summary_from_metadata(
        metadata: &PhysicalMetadataFile,
    ) -> NativeMetadataStateSummary {
        NativeMetadataStateSummary {
            protocol_version: metadata.protocol_version.clone(),
            generated_at_unix_ms: metadata.generated_at_unix_ms,
            last_loaded_from: metadata.last_loaded_from.clone(),
            last_healed_at_unix_ms: metadata.last_healed_at_unix_ms,
        }
    }

    pub(crate) fn inspect_native_header_against_metadata(
        native: PhysicalFileHeader,
        metadata: &PhysicalMetadataFile,
    ) -> NativeHeaderInspection {
        let expected = Self::native_header_from_metadata(metadata);
        let mut mismatches = Vec::new();

        if native.format_version != expected.format_version {
            mismatches.push(NativeHeaderMismatch {
                field: "format_version",
                native: native.format_version.to_string(),
                expected: expected.format_version.to_string(),
            });
        }
        if native.sequence != expected.sequence {
            mismatches.push(NativeHeaderMismatch {
                field: "sequence",
                native: native.sequence.to_string(),
                expected: expected.sequence.to_string(),
            });
        }
        if native.manifest_oldest_root != expected.manifest_oldest_root {
            mismatches.push(NativeHeaderMismatch {
                field: "manifest_oldest_root",
                native: native.manifest_oldest_root.to_string(),
                expected: expected.manifest_oldest_root.to_string(),
            });
        }
        if native.manifest_root != expected.manifest_root {
            mismatches.push(NativeHeaderMismatch {
                field: "manifest_root",
                native: native.manifest_root.to_string(),
                expected: expected.manifest_root.to_string(),
            });
        }
        if native.free_set_root != expected.free_set_root {
            mismatches.push(NativeHeaderMismatch {
                field: "free_set_root",
                native: native.free_set_root.to_string(),
                expected: expected.free_set_root.to_string(),
            });
        }
        if native.collection_root_count != expected.collection_root_count {
            mismatches.push(NativeHeaderMismatch {
                field: "collection_root_count",
                native: native.collection_root_count.to_string(),
                expected: expected.collection_root_count.to_string(),
            });
        }
        if native.snapshot_count != expected.snapshot_count {
            mismatches.push(NativeHeaderMismatch {
                field: "snapshot_count",
                native: native.snapshot_count.to_string(),
                expected: expected.snapshot_count.to_string(),
            });
        }
        if native.index_count != expected.index_count {
            mismatches.push(NativeHeaderMismatch {
                field: "index_count",
                native: native.index_count.to_string(),
                expected: expected.index_count.to_string(),
            });
        }
        if native.catalog_collection_count != expected.catalog_collection_count {
            mismatches.push(NativeHeaderMismatch {
                field: "catalog_collection_count",
                native: native.catalog_collection_count.to_string(),
                expected: expected.catalog_collection_count.to_string(),
            });
        }
        if native.catalog_total_entities != expected.catalog_total_entities {
            mismatches.push(NativeHeaderMismatch {
                field: "catalog_total_entities",
                native: native.catalog_total_entities.to_string(),
                expected: expected.catalog_total_entities.to_string(),
            });
        }
        if native.export_count != expected.export_count {
            mismatches.push(NativeHeaderMismatch {
                field: "export_count",
                native: native.export_count.to_string(),
                expected: expected.export_count.to_string(),
            });
        }
        if native.graph_projection_count != expected.graph_projection_count {
            mismatches.push(NativeHeaderMismatch {
                field: "graph_projection_count",
                native: native.graph_projection_count.to_string(),
                expected: expected.graph_projection_count.to_string(),
            });
        }
        if native.analytics_job_count != expected.analytics_job_count {
            mismatches.push(NativeHeaderMismatch {
                field: "analytics_job_count",
                native: native.analytics_job_count.to_string(),
                expected: expected.analytics_job_count.to_string(),
            });
        }
        if native.manifest_event_count != expected.manifest_event_count {
            mismatches.push(NativeHeaderMismatch {
                field: "manifest_event_count",
                native: native.manifest_event_count.to_string(),
                expected: expected.manifest_event_count.to_string(),
            });
        }

        NativeHeaderInspection {
            native,
            expected,
            consistent: mismatches.is_empty(),
            mismatches,
        }
    }

    pub(crate) fn repair_policy_for_inspection(
        inspection: &NativeHeaderInspection,
    ) -> NativeHeaderRepairPolicy {
        if inspection.consistent {
            return NativeHeaderRepairPolicy::InSync;
        }

        if inspection.expected.sequence >= inspection.native.sequence {
            NativeHeaderRepairPolicy::RepairNativeFromMetadata
        } else {
            NativeHeaderRepairPolicy::NativeAheadOfMetadata
        }
    }

    pub(crate) fn prune_export_registry(&self, exports: &mut Vec<ExportDescriptor>) {
        let retention = self.options.export_retention.max(1);
        if exports.len() <= retention {
            return;
        }

        exports.sort_by_key(|export| export.created_at_unix_ms);
        let removed: Vec<ExportDescriptor> =
            exports.drain(0..(exports.len() - retention)).collect();

        for export in removed {
            let _ = fs::remove_file(&export.data_path);
            let _ = fs::remove_file(&export.metadata_path);
            let binary_path = PhysicalMetadataFile::metadata_binary_path_for(std::path::Path::new(
                &export.data_path,
            ));
            let _ = fs::remove_file(binary_path);
        }
    }

    pub(crate) fn runtime_index_catalog(&self) -> IndexCatalog {
        let mut catalog = IndexCatalog::register_default_vector_graph(
            self.options.has_capability(Capability::Table),
            self.options.has_capability(Capability::Graph),
        );
        if self.options.has_capability(Capability::FullText) {
            catalog.register(RuntimeIndexConfig::new(
                "text-fulltext",
                IndexKind::FullText,
            ));
            catalog.register(RuntimeIndexConfig::new(
                "document-pathvalue",
                IndexKind::DocumentPathValue,
            ));
        }
        catalog.register(RuntimeIndexConfig::new(
            "search-hybrid",
            IndexKind::HybridSearch,
        ));
        catalog
    }

    pub(crate) fn physical_index_state(&self) -> Vec<PhysicalIndexState> {
        // Use a lightweight catalog snapshot that does NOT call physical_metadata()
        // to avoid infinite recursion: physical_metadata → metadata_from_native_state
        // → physical_index_state → catalog_model_snapshot → physical_metadata → ...
        let catalog = self.runtime_index_catalog();
        let snapshot = crate::catalog::snapshot_store_with_declarations(
            "reddb",
            self.store.as_ref(),
            Some(&catalog),
            None, // No declarations — breaks the recursive cycle
            None, // No contracts — avoids pulling physical metadata during bootstrap
        );
        let mut metrics_by_name = std::collections::BTreeMap::new();
        for metric in &snapshot.indices {
            metrics_by_name.insert(metric.name.clone(), metric.clone());
        }

        let mut states = Vec::new();
        for collection in snapshot.collections {
            // This infallible snapshot only observes resident entities. A cold
            // base, including one with a resident overlay, cannot supply an
            // inferred model here. The caller reconciles its durable index
            // descriptors from the native registry and physical metadata.
            // Treating an unobserved base as Mixed invents graph/search indexes
            // on ordinary tables each time metadata is republished.
            if self
                .store
                .get_collection(&collection.name)
                .is_some_and(|manager| manager.has_backing())
            {
                continue;
            }
            for index_name in &collection.indices {
                let metric = metrics_by_name.get(index_name);
                let kind = metric
                    .map(|metric| metric.kind)
                    .unwrap_or_else(|| infer_collection_index_kind(collection.model, index_name));
                let entries = estimate_index_entries(&collection, kind);
                states.push(PhysicalIndexState {
                    name: format!("{}::{}", collection.name, index_name),
                    kind,
                    collection: Some(collection.name.clone()),
                    enabled: metric.map(|metric| metric.enabled).unwrap_or(true),
                    entries,
                    estimated_memory_bytes: estimate_index_memory(entries, kind),
                    last_refresh_ms: metric.and_then(|metric| metric.last_refresh_ms),
                    backend: index_backend_name(kind).to_string(),
                    artifact_kind: None,
                    artifact_root_page: None,
                    artifact_checksum: None,
                    build_state: "catalog-derived".to_string(),
                });
            }
        }

        states
    }

    pub(crate) fn physical_collection_roots(&self) -> BTreeMap<String, u64> {
        let mut roots = BTreeMap::new();

        for name in self.store.list_collections() {
            let Some(manager) = self.store.get_collection(&name) else {
                continue;
            };

            let stats = manager.stats();
            let mut root = fnv1a_seed();
            fnv1a_hash_value(&mut root, &name);
            fnv1a_hash_value(&mut root, &stats.total_entities);
            fnv1a_hash_value(&mut root, &stats.growing_count);
            fnv1a_hash_value(&mut root, &stats.sealed_count);
            fnv1a_hash_value(&mut root, &stats.archived_count);
            fnv1a_hash_value(&mut root, &stats.total_memory_bytes);
            fnv1a_hash_value(&mut root, &stats.seal_ops);
            fnv1a_hash_value(&mut root, &stats.consolidation.runs_completed);

            let root = manager.cached_physical_root(root, || {
                manager.for_each_entity_in_id_order(|entity| {
                    record_physical_root_row_scan(&name);
                    fnv1a_hash_value(&mut root, &entity.id.raw());
                    fnv1a_hash_value(&mut root, &entity.kind);
                    fnv1a_hash_value(&mut root, &entity.created_at);
                    fnv1a_hash_value(&mut root, &entity.updated_at);
                    fnv1a_hash_value(&mut root, &entity.data);
                    fnv1a_hash_value(&mut root, &entity.sequence_id);
                    fnv1a_hash_value(&mut root, &entity.embeddings().len());
                    fnv1a_hash_value(&mut root, &entity.cross_refs().len());
                    true
                });
                root
            });

            roots.insert(name, root);
        }

        roots
    }

    // ========================================================================
    // Reference Helpers - For Metadata Linking
    // ========================================================================

    /// Create a reference to a table row
    pub fn table_ref(&self, table: impl Into<String>, row_id: u64) -> TableRef {
        TableRef::new(table, row_id)
    }

    /// Create a reference to a graph node
    pub fn node_ref(&self, collection: impl Into<String>, node_id: EntityId) -> NodeRef {
        NodeRef::new(collection, node_id)
    }

    /// Create a reference to a vector
    pub fn vector_ref(&self, collection: impl Into<String>, vector_id: EntityId) -> VectorRef {
        VectorRef::new(collection, vector_id)
    }

    // ========================================================================
    // Query API
    // ========================================================================

    /// Start building a query
    pub fn query(&self) -> QueryBuilder {
        QueryBuilder::new(self.store.clone())
    }

    /// Quick vector similarity search.
    ///
    /// For collections with >= 100 vectors a lazily-built HNSW index is used
    /// for fast approximate nearest-neighbor lookup.  Smaller collections fall
    /// back to an exact brute-force scan so that the overhead of building an
    /// index is avoided when it would not pay off.
    pub fn similar(&self, collection: &str, vector: &[f32], k: usize) -> Vec<SimilarResult> {
        if self.store.get_collection(collection).is_none() {
            return Vec::new();
        }

        // Try the HNSW fast path for collections with enough vectors.
        if let Some(index) = self.get_or_build_hnsw_index(collection, vector.len()) {
            let hnsw = index.read().unwrap_or_else(|e| e.into_inner());
            let results = hnsw.search(vector, k);
            let mapped = self.hnsw_results_to_similar(collection, &results);
            if !mapped.is_empty() {
                return mapped;
            }
        }

        // Fallback: brute-force scan (small / mixed-type collections).
        self.similar_brute_force(collection, vector, k)
    }

    /// Brute-force cosine similarity scan (exact results, O(n)).
    fn similar_brute_force(
        &self,
        collection: &str,
        vector: &[f32],
        k: usize,
    ) -> Vec<SimilarResult> {
        let manager = match self.store.get_collection(collection) {
            Some(m) => m,
            None => return Vec::new(),
        };

        let entities = manager.query_all(|_| true);
        let mut results: Vec<SimilarResult> = entities
            .iter()
            .filter_map(|e| {
                let score = match &e.data {
                    EntityData::Vector(v) => cosine_similarity(vector, &v.dense),
                    _ => e
                        .embeddings()
                        .iter()
                        .map(|emb| cosine_similarity(vector, &emb.vector))
                        .fold(0.0f32, f32::max),
                };
                let distance = (1.0 - score).max(0.0);
                if score > 0.0 {
                    Some(SimilarResult {
                        entity_id: e.id,
                        score,
                        distance,
                        entity: e.clone(),
                    })
                } else {
                    None
                }
            })
            .collect();

        results.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.truncate(k);
        results
    }

    /// Return (or lazily build) a per-collection HNSW index.
    ///
    /// Returns `None` when the collection has fewer than 100 dense vectors
    /// (the brute-force path is cheaper for tiny collections) or when there
    /// is a dimension mismatch with the query vector.
    ///
    /// The cached index is automatically invalidated when the live entity
    /// count in the collection changes, so inserts and deletes are picked up
    /// transparently without requiring explicit invalidation calls.
    fn get_or_build_hnsw_index(
        &self,
        collection: &str,
        query_dim: usize,
    ) -> Option<Arc<RwLock<HnswIndex>>> {
        let manager = self.store.get_collection(collection)?;
        let live_count = manager.count();

        // Fast path: check if a fresh index already exists.
        {
            let indexes = self
                .vector_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = indexes.get(collection) {
                if cached.entity_count == live_count {
                    return Some(Arc::clone(&cached.index));
                }
            }
        }

        // Either no cached index exists or it is stale -- (re)build it.
        let entities = manager.query_all(|_| true);

        let vectors: Vec<(u64, Vec<f32>)> = entities
            .iter()
            .filter_map(|e| match &e.data {
                EntityData::Vector(v) if !v.dense.is_empty() && v.dense.len() == query_dim => {
                    Some((e.id.raw(), v.dense.clone()))
                }
                _ => None,
            })
            .collect();

        // Only build the HNSW index when there are enough vectors to justify it.
        const MIN_VECTORS_FOR_HNSW: usize = 100;
        if vectors.len() < MIN_VECTORS_FOR_HNSW {
            return None;
        }

        // Build the HNSW index with cosine distance (matching the brute-force path).
        let config = crate::storage::engine::HnswConfig::with_m(16)
            .with_metric(crate::storage::engine::DistanceMetric::Cosine)
            .with_ef_construction(100)
            .with_ef_search(50);
        let mut hnsw = HnswIndex::new(query_dim, config);

        for (id, vec) in &vectors {
            hnsw.insert_with_id(*id, vec.clone());
        }

        let index = Arc::new(RwLock::new(hnsw));

        // Store in the cache (double-check pattern to avoid duplicate builds).
        let mut indexes = self
            .vector_indexes
            .write()
            .unwrap_or_else(|e| e.into_inner());
        // Re-check under write lock: another thread may have built in the meantime.
        if let Some(cached) = indexes.get(collection) {
            if cached.entity_count == live_count {
                return Some(Arc::clone(&cached.index));
            }
        }
        indexes.insert(
            collection.to_string(),
            CachedVectorIndex {
                index: Arc::clone(&index),
                entity_count: live_count,
            },
        );
        Some(index)
    }

    /// Convert HNSW `DistanceResult`s back to the DevX `SimilarResult` type.
    fn hnsw_results_to_similar(
        &self,
        collection: &str,
        results: &[crate::storage::engine::DistanceResult],
    ) -> Vec<SimilarResult> {
        results
            .iter()
            .filter_map(|dr| {
                let entity_id = EntityId::new(dr.id);
                let entity = self.store.get(collection, entity_id)?;
                // Cosine distance = 1 - similarity.
                let score = (1.0 - dr.distance).max(0.0);
                if score > 0.0 {
                    Some(SimilarResult {
                        entity_id,
                        score,
                        distance: dr.distance,
                        entity,
                    })
                } else {
                    None
                }
            })
            .collect()
    }

    /// Invalidate the cached HNSW index for a collection.
    ///
    /// Called after vector inserts / deletes so the next search lazily rebuilds
    /// a fresh index that includes the new data.
    pub(crate) fn invalidate_vector_index(&self, collection: &str) {
        let mut indexes = self
            .vector_indexes
            .write()
            .unwrap_or_else(|e| e.into_inner());
        indexes.remove(collection);
    }

    /// Get entity by ID from any collection
    pub fn get(&self, id: EntityId) -> Option<UnifiedEntity> {
        self.store.get_any(id).map(|(_, e)| e)
    }

    /// Get entity with its collection name
    pub fn get_with_collection(&self, id: EntityId) -> Option<(String, UnifiedEntity)> {
        self.store.get_any(id)
    }

    // ========================================================================
    // Batch Operations - Performance
    // ========================================================================

    /// Batch get multiple entities by ID. More efficient than N individual get() calls.
    pub fn batch_get(&self, ids: &[EntityId]) -> Vec<Option<UnifiedEntity>> {
        ids.iter().map(|id| self.get(*id)).collect()
    }

    /// Start a batch operation for bulk inserts
    pub fn batch(&self) -> BatchBuilder {
        BatchBuilder::new(self.store.clone(), self.preprocessors.clone())
            .with_runtime(self.runtime.get().cloned())
    }

    // ========================================================================
    // Preprocessing
    // ========================================================================

    /// Add a preprocessor hook
    pub fn add_preprocessor(&mut self, preprocessor: Box<dyn Preprocessor>) {
        let mut preprocessors = self
            .preprocessors
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        preprocessors.push(Arc::from(preprocessor));
    }

    // ========================================================================
    // Cross-Reference Navigation
    // ========================================================================

    /// Get all entities linked FROM the given entity
    pub fn linked_from(&self, id: EntityId) -> Vec<LinkedEntity> {
        self.store
            .get_refs_from(id)
            .into_iter()
            .filter_map(|(target_id, ref_type, collection)| {
                self.store
                    .get(&collection, target_id)
                    .map(|entity| LinkedEntity {
                        entity,
                        ref_type,
                        collection,
                    })
            })
            .collect()
    }

    /// Get all entities linked TO the given entity
    pub fn linked_to(&self, id: EntityId) -> Vec<LinkedEntity> {
        self.store
            .get_refs_to(id)
            .into_iter()
            .filter_map(|(source_id, ref_type, collection)| {
                self.store
                    .get(&collection, source_id)
                    .map(|entity| LinkedEntity {
                        entity,
                        ref_type,
                        collection,
                    })
            })
            .collect()
    }

    /// Get the underlying store (for advanced operations)
    pub fn store(&self) -> Arc<UnifiedStore> {
        self.store.clone()
    }

    /// Per-process registry of `vector.turbo` collection state (issue
    /// #693). Lazily allocated on first access; the inner map holds an
    /// `Arc<TurboCollectionState>` per turbo collection so concurrent
    /// SEARCHers and INSERTers can share the in-memory index without
    /// holding the outer map lock for the whole operation.
    pub(crate) fn turbo_collections(
        &self,
    ) -> &Arc<
        parking_lot::Mutex<
            std::collections::HashMap<
                String,
                Arc<crate::runtime::vector_turbo_kind::TurboCollectionState>,
            >,
        >,
    > {
        self.turbo_collections
            .get_or_init(|| Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())))
    }

    /// Look up (or lazily create) the runtime state for a turbo
    /// collection. Returns `None` for collections that are not marked
    /// `turbo` in the catalog.
    ///
    /// Lazy creation matters for two reasons: (a) a fresh process
    /// reopens a persistent DB without any turbo state in memory; (b)
    /// the contract (dim + metric) is read here instead of being
    /// stored separately, which keeps the catalog as the single source
    /// of truth.
    pub(crate) fn turbo_state(
        &self,
        collection: &str,
    ) -> Option<Arc<crate::runtime::vector_turbo_kind::TurboCollectionState>> {
        if !crate::runtime::vector_turbo_kind::is_turbo_for_db(self, collection) {
            return None;
        }
        let map = self.turbo_collections();
        {
            let guard = map.lock();
            if let Some(state) = guard.get(collection) {
                return Some(Arc::clone(state));
            }
        }
        let contract = self.collection_contract(collection)?;
        let dim = contract.vector_dimension?;
        let metric = contract
            .vector_metric
            .unwrap_or(crate::storage::engine::distance::DistanceMetric::Cosine);
        let state = Arc::new(
            crate::runtime::vector_turbo_kind::TurboCollectionState::new(
                dim,
                metric,
                self.store.pager(),
            ),
        );
        // Native artifacts belong to the .rdb checkpoint. Leave the optional
        // standalone snapshot sink unset instead of creating a .tv sidecar.
        let mut guard = map.lock();
        let inserted_now = !guard.contains_key(collection);
        let entry = guard
            .entry(collection.to_string())
            .or_insert_with(|| Arc::clone(&state));
        let handle = Arc::clone(entry);
        drop(guard);
        // Issue #673 — first materialisation of this collection's
        // state kicks off a background rebuild worker. Non-vector
        // traffic is unaffected (it never reaches `turbo_state`);
        // vector SEARCH/INSERT observes the readiness flag via
        // `wait_until_ready` instead of blocking inline on the
        // synchronous lazy populate.
        #[cfg(target_family = "wasm")]
        if inserted_now {
            crate::runtime::vector_turbo_kind::rebuild_and_publish(
                &self.store,
                collection,
                &handle,
            );
        }
        #[cfg(not(target_family = "wasm"))]
        if inserted_now {
            let join = crate::runtime::vector_turbo_kind::spawn_background_rebuild(
                Arc::clone(&self.store),
                collection.to_string(),
                Arc::clone(&handle),
            );
            self.turbo_rebuild_workers.lock().push(join);
        }
        Some(handle)
    }

    /// Lazily-initialised ML runtime. First caller wins; subsequent
    /// callers observe the same instance. The active version of each
    /// model is stored by `save_model` and loaded at the start.
    pub fn ml_runtime(&self) -> &crate::storage::ml::MlRuntime {
        self.ml_runtime.get_or_init(|| {
            crate::storage::ml::MlRuntime::in_memory(std::sync::Arc::new(
                // No-op work fn — the SQL scalars call predict
                // synchronously; async training jobs come in a later
                // sprint alongside `CREATE MODEL`.
                |_handle| Ok(String::new()),
            ))
        })
    }

    /// Semantic cache for `SEMANTIC_CACHE_*` scalars. All users share its
    /// size limit, but each finds only their own entries. Uses
    /// default config until a `SET SEMANTIC_CACHE` admin surface
    /// lands.
    pub fn semantic_cache(&self) -> &Arc<crate::storage::ml::SemanticCache> {
        self.semantic_cache.get_or_init(|| {
            Arc::new(crate::storage::ml::SemanticCache::new(
                crate::storage::ml::SemanticCacheConfig::default(),
            ))
        })
    }

    /// Lazily-initialised hypertable registry. Populated by `CREATE
    /// HYPERTABLE` DDL; consumed by chunk routing + retention.
    pub fn hypertables(&self) -> &Arc<crate::storage::timeseries::HypertableRegistry> {
        self.hypertables
            .get_or_init(|| Arc::new(crate::storage::timeseries::HypertableRegistry::new()))
    }

    /// Lazily-initialised Frozen RDOC Document Bitmap-Cache registry.
    pub fn doc_bitmap_cache(&self) -> &Arc<crate::storage::doc_bitmap_cache::DocBitmapCache> {
        self.doc_bitmap_cache
            .get_or_init(|| Arc::new(crate::storage::doc_bitmap_cache::DocBitmapCache::new()))
    }

    /// Lock-free exact byte footprint of cached document bitmaps without
    /// initialising the lazy registry when unused.
    #[inline]
    pub fn doc_bitmap_cache_bytes_in_use(&self) -> u64 {
        self.doc_bitmap_cache
            .get()
            .map_or(0, |cache| cache.bytes_in_use())
    }

    /// Live number of cached document bitmap entries without initialising the
    /// lazy registry when unused.
    #[inline]
    pub fn doc_bitmap_cache_entries(&self) -> u64 {
        self.doc_bitmap_cache
            .get()
            .map_or(0, |cache| cache.entries_count())
    }

    /// Gracefully shed document bitmap tiers under memory pressure without
    /// initialising the lazy registry when unused.
    pub fn shed_doc_bitmap_cache_under_pressure(&self, quarters: u64) -> usize {
        self.doc_bitmap_cache
            .get()
            .map_or(0, |cache| cache.shed_under_pressure(quarters))
    }

    /// Lazily-initialised `SQ8` quantized vector index cache.
    pub fn vector_sq8_cache(&self) -> &Arc<crate::storage::engine::vector_sq8::VectorSq8Cache> {
        self.vector_sq8_cache
            .get_or_init(|| Arc::new(crate::storage::engine::vector_sq8::VectorSq8Cache::new()))
    }

    /// Resident payload bytes retained by cached `SQ8` vector indexes without
    /// initialising the lazy registry when unused.
    #[inline]
    pub fn vector_sq8_cache_bytes_in_use(&self) -> u64 {
        self.vector_sq8_cache
            .get()
            .map_or(0, |cache| cache.bytes_in_use())
    }

    /// Number of collections with an active cached `SQ8` vector index without
    /// initialising the lazy registry when unused.
    #[inline]
    pub fn vector_sq8_cache_entries(&self) -> u64 {
        self.vector_sq8_cache
            .get()
            .map_or(0, |cache| cache.entries_count())
    }

    /// Total quantized vectors retained in `VectorSq8Cache` without
    /// initialising the lazy registry when unused.
    #[inline]
    pub fn vector_sq8_cache_vectors(&self) -> u64 {
        self.vector_sq8_cache
            .get()
            .map_or(0, |cache| cache.vectors_count())
    }

    /// Gracefully shed cached `SQ8` vector indexes under memory pressure without
    /// initialising the lazy registry when unused.
    pub fn shed_vector_sq8_cache_under_pressure(&self, quarters: u64) -> usize {
        self.vector_sq8_cache
            .get()
            .map_or(0, |cache| cache.shed_under_pressure(quarters))
    }

    /// Lazily-initialised continuous-aggregate engine. Populated by
    /// `CA_REGISTER` and read by `CA_REFRESH` / `CA_STATE` scalars.
    pub fn continuous_aggregates(
        &self,
    ) -> &Arc<crate::storage::timeseries::continuous_aggregate::ContinuousAggregateEngine> {
        self.continuous_aggregates.get_or_init(|| {
            Arc::new(
                crate::storage::timeseries::continuous_aggregate::ContinuousAggregateEngine::new(),
            )
        })
    }

    pub(crate) fn is_binary_dump(path: &Path) -> Result<bool, std::io::Error> {
        let mut file = File::open(path)?;
        let mut magic = [0u8; 4];
        let read = file.read(&mut magic)?;
        Ok(read == 4 && reddb_file::native_store_magic_matches(&magic))
    }
}

#[cfg(not(test))]
fn record_physical_root_row_scan(_collection: &str) {}

#[cfg(test)]
std::thread_local! {
    static PHYSICAL_ROOT_ROW_SCANS: std::cell::RefCell<std::collections::BTreeMap<String, u64>> =
        const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
}

#[cfg(test)]
fn record_physical_root_row_scan(collection: &str) {
    PHYSICAL_ROOT_ROW_SCANS.with(|scans| {
        *scans
            .borrow_mut()
            .entry(collection.to_string())
            .or_default() += 1;
    });
}

#[cfg(test)]
impl RedDB {
    pub(crate) fn reset_physical_root_row_scans_for_test(&self) {
        PHYSICAL_ROOT_ROW_SCANS.with(|scans| scans.borrow_mut().clear());
    }

    pub(crate) fn physical_root_row_scans_for_test(
        &self,
    ) -> std::collections::BTreeMap<String, u64> {
        PHYSICAL_ROOT_ROW_SCANS.with(|scans| scans.borrow().clone())
    }
}

#[cfg(test)]
mod artifact_memory_tests {
    use super::*;

    #[test]
    fn physical_roots_hash_borrowed_payloads_without_rendered_copies() {
        fn legacy_root(db: &RedDB) -> u64 {
            fn hash<T: Debug>(root: &mut u64, value: &T) {
                fnv1a_hash_bytes(root, format!("{value:?}").as_bytes());
            }
            let manager = db.store().get_collection("root_source").expect("source");
            let stats = manager.stats();
            let mut root = fnv1a_seed();
            hash(&mut root, &"root_source".to_string());
            hash(&mut root, &stats.total_entities);
            hash(&mut root, &stats.growing_count);
            hash(&mut root, &stats.sealed_count);
            hash(&mut root, &stats.archived_count);
            hash(&mut root, &stats.total_memory_bytes);
            hash(&mut root, &stats.seal_ops);
            hash(&mut root, &stats.consolidation.runs_completed);
            manager.for_each_entity_in_id_order(|entity| {
                hash(&mut root, &entity.id.raw());
                hash(&mut root, &entity.kind);
                hash(&mut root, &entity.created_at);
                hash(&mut root, &entity.updated_at);
                hash(&mut root, &entity.data);
                hash(&mut root, &entity.sequence_id);
                hash(&mut root, &entity.embeddings().len());
                hash(&mut root, &entity.cross_refs().len());
                true
            });
            root
        }

        let runtime =
            crate::RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE root_source (payload BLOB, label TEXT, body JSON)")
            .expect("table");
        let db = runtime.db();
        let manager = db.store().get_collection("root_source").expect("source");
        let mut entity = UnifiedEntity::table_row(
            EntityId::new(1001),
            "root_source",
            1,
            vec![
                Value::Blob(vec![255; 2 * 1024 * 1024]),
                Value::text("escaped\n\t\0\"\\ and Unicode ç🦀"),
                Value::Json(br#"{"nested":[null,true,17,"kept"]}"#.to_vec()),
            ],
        );
        manager.insert(entity.clone()).expect("source row");
        let expected = legacy_root(&db);
        let (roots, measured) = crate::storage::no_malloc_hot_paths::measure_allocations(|| {
            db.physical_collection_roots()
        });
        assert_eq!(roots["root_source"], expected, "retain legacy hash bytes");
        eprintln!(
            "physical root allocation bytes: {}",
            measured.allocated_bytes
        );
        assert!(
            measured.allocated_bytes < 64 * 1024,
            "fingerprinting must not render the borrowed payload: {measured:?}"
        );
        assert_eq!(db.physical_collection_roots(), roots, "unchanged cache");
        let EntityData::Row(row) = &mut entity.data else {
            unreachable!("fixture is a table row");
        };
        row.columns[0] = Value::Blob(vec![254; 2 * 1024 * 1024]);
        manager
            .update(entity)
            .expect("replace payload of equal size");
        let updated = db.physical_collection_roots();
        assert_ne!(updated["root_source"], roots["root_source"]);
        assert_eq!(updated["root_source"], legacy_root(&db));
    }
}
