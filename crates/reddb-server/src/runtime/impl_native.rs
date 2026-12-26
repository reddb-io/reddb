use super::*;

impl RedDBRuntime {
    pub fn snapshots(&self) -> RedDBResult<Vec<SnapshotDescriptor>> {
        let snapshots = self.inner.db.snapshot().snapshots();
        if snapshots.is_empty() {
            return Err(RedDBError::NotFound("physical metadata".to_string()));
        }
        Ok(snapshots)
    }

    pub fn create_snapshot(&self) -> RedDBResult<SnapshotDescriptor> {
        self.checkpoint_without_columns()?;
        if let Some(snapshot) = self.inner.db.snapshot().snapshots().last().cloned() {
            return Ok(snapshot);
        }

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let (sequence, collection_count, total_entities) =
            if let Some(state) = self.inner.db.snapshot().native_physical_state() {
                let (collection_count, total_entities) = state
                    .catalog
                    .as_ref()
                    .map(|catalog| {
                        (
                            catalog.collection_count as usize,
                            catalog.total_entities as usize,
                        )
                    })
                    .unwrap_or_else(|| {
                        let catalog = self.inner.db.snapshot().catalog_snapshot();
                        (catalog.total_collections, catalog.total_entities)
                    });
                (state.header.sequence, collection_count, total_entities)
            } else {
                let catalog = self.inner.db.snapshot().catalog_snapshot();
                let sequence = self
                    .inner
                    .db
                    .snapshot()
                    .physical_metadata()
                    .map(|metadata| metadata.superblock.sequence)
                    .unwrap_or(1);
                (sequence, catalog.total_collections, catalog.total_entities)
            };

        Ok(SnapshotDescriptor {
            snapshot_id: sequence,
            created_at_unix_ms: now,
            superblock_sequence: sequence,
            collection_count,
            total_entities,
        })
    }

    pub fn exports(&self) -> RedDBResult<Vec<ExportDescriptor>> {
        Ok(self.inner.db.snapshot().exports())
    }

    pub fn native_header(&self) -> RedDBResult<PhysicalFileHeader> {
        self.inner
            .db
            .snapshot()
            .store()
            .physical_file_header()
            .ok_or_else(|| RedDBError::NotFound("native physical header".to_string()))
    }

    pub fn native_collection_roots(&self) -> RedDBResult<std::collections::BTreeMap<String, u64>> {
        self.inner
            .db
            .snapshot()
            .native_collection_roots()
            .ok_or_else(|| RedDBError::NotFound("native collection roots".to_string()))
    }

    pub fn native_manifest_summary(&self) -> RedDBResult<NativeManifestSummary> {
        self.inner
            .db
            .snapshot()
            .native_manifest_summary()
            .ok_or_else(|| RedDBError::NotFound("native manifest summary".to_string()))
    }

    pub fn native_registry_summary(&self) -> RedDBResult<NativeRegistrySummary> {
        self.inner
            .db
            .snapshot()
            .native_registry_summary()
            .ok_or_else(|| RedDBError::NotFound("native registry summary".to_string()))
    }

    pub fn native_recovery_summary(&self) -> RedDBResult<NativeRecoverySummary> {
        self.inner
            .db
            .snapshot()
            .native_recovery_summary()
            .ok_or_else(|| RedDBError::NotFound("native recovery summary".to_string()))
    }

    pub fn native_catalog_summary(&self) -> RedDBResult<NativeCatalogSummary> {
        self.inner
            .db
            .snapshot()
            .native_catalog_summary()
            .ok_or_else(|| RedDBError::NotFound("native catalog summary".to_string()))
    }

    pub fn native_physical_state(&self) -> RedDBResult<NativePhysicalState> {
        self.inner
            .db
            .snapshot()
            .native_physical_state()
            .ok_or_else(|| RedDBError::NotFound("native physical state".to_string()))
    }

    pub fn native_vector_artifact_pages(
        &self,
    ) -> RedDBResult<Vec<crate::storage::unified::store::NativeVectorArtifactPageSummary>> {
        self.inner
            .db
            .snapshot()
            .native_vector_artifact_pages()
            .ok_or_else(|| RedDBError::NotFound("native vector artifact pages".to_string()))
    }

    pub fn inspect_native_vector_artifact(
        &self,
        collection: &str,
        artifact_kind: Option<&str>,
    ) -> RedDBResult<crate::storage::unified::devx::NativeVectorArtifactInspection> {
        self.inner
            .db
            .snapshot()
            .inspect_native_vector_artifact(collection, artifact_kind)
            .map_err(|err| {
                if err.contains("not found") || err.contains("not available") {
                    RedDBError::NotFound(err)
                } else {
                    RedDBError::Internal(err)
                }
            })
    }

    pub fn warmup_native_vector_artifact(
        &self,
        collection: &str,
        artifact_kind: Option<&str>,
    ) -> RedDBResult<crate::storage::unified::devx::NativeVectorArtifactInspection> {
        self.inner
            .db
            .snapshot()
            .warmup_native_vector_artifact(collection, artifact_kind)
            .map_err(|err| {
                if err.contains("not found") || err.contains("not available") {
                    RedDBError::NotFound(err)
                } else {
                    RedDBError::Internal(err)
                }
            })
    }

    pub fn inspect_native_vector_artifacts(
        &self,
    ) -> RedDBResult<crate::storage::unified::devx::NativeVectorArtifactBatchInspection> {
        self.inner
            .db
            .snapshot()
            .inspect_native_vector_artifacts()
            .map_err(|err| {
                if err.contains("not available") {
                    RedDBError::NotFound(err)
                } else {
                    RedDBError::Internal(err)
                }
            })
    }

    pub fn warmup_native_vector_artifacts(
        &self,
    ) -> RedDBResult<crate::storage::unified::devx::NativeVectorArtifactBatchInspection> {
        self.inner
            .db
            .snapshot()
            .warmup_native_vector_artifacts()
            .map_err(|err| {
                if err.contains("not available") {
                    RedDBError::NotFound(err)
                } else {
                    RedDBError::Internal(err)
                }
            })
    }

    pub fn native_header_repair_policy(&self) -> RedDBResult<String> {
        let policy = self
            .inner
            .db
            .snapshot()
            .native_header_repair_policy()
            .ok_or_else(|| {
                RedDBError::NotFound("native physical header repair policy".to_string())
            })?;
        Ok(match policy {
            crate::storage::NativeHeaderRepairPolicy::InSync => "in_sync",
            crate::storage::NativeHeaderRepairPolicy::RepairNativeFromMetadata => {
                "repair_native_from_metadata"
            }
            crate::storage::NativeHeaderRepairPolicy::NativeAheadOfMetadata => {
                "native_ahead_of_metadata"
            }
        }
        .to_string())
    }

    pub fn repair_native_header_from_metadata(&self) -> RedDBResult<String> {
        let policy = self
            .inner
            .db
            .snapshot()
            .repair_native_header_from_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(match policy {
            crate::storage::NativeHeaderRepairPolicy::InSync => "in_sync",
            crate::storage::NativeHeaderRepairPolicy::RepairNativeFromMetadata => {
                "repair_native_from_metadata"
            }
            crate::storage::NativeHeaderRepairPolicy::NativeAheadOfMetadata => {
                "native_ahead_of_metadata"
            }
        }
        .to_string())
    }

    pub fn rebuild_physical_metadata_from_native_state(&self) -> RedDBResult<bool> {
        self.inner
            .db
            .snapshot()
            .rebuild_physical_metadata_from_native_state()
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn repair_native_physical_state_from_metadata(&self) -> RedDBResult<bool> {
        self.inner
            .db
            .snapshot()
            .repair_native_physical_state_from_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn native_metadata_state_summary(
        &self,
    ) -> RedDBResult<crate::storage::unified::store::NativeMetadataStateSummary> {
        self.inner
            .db
            .snapshot()
            .native_metadata_state_summary()
            .ok_or_else(|| RedDBError::NotFound("native metadata state".to_string()))
    }

    pub fn physical_authority_status(
        &self,
    ) -> crate::storage::unified::devx::PhysicalAuthorityStatus {
        self.inner.db.snapshot().physical_authority_status()
    }

    pub fn readiness_for_query(&self) -> bool {
        self.inner.db.snapshot().readiness_for_query()
    }

    pub fn readiness_for_query_serverless(&self) -> bool {
        self.inner.db.snapshot().readiness_for_query_serverless()
    }

    pub fn readiness_for_write(&self) -> bool {
        self.inner.db.snapshot().readiness_for_write() && !self.is_replica()
    }

    pub fn readiness_for_write_serverless(&self) -> bool {
        self.inner.db.snapshot().readiness_for_write_serverless() && !self.is_replica()
    }

    pub fn readiness_for_repair(&self) -> bool {
        self.inner.db.snapshot().readiness_for_repair()
    }

    pub fn readiness_for_repair_serverless(&self) -> bool {
        self.inner.db.snapshot().readiness_for_repair_serverless()
    }

    pub fn manifest_events(&self) -> RedDBResult<Vec<ManifestEvent>> {
        if let Some(metadata) = self.inner.db.snapshot().physical_metadata() {
            return Ok(metadata.manifest_events);
        }
        if let Some(summary) = self.inner.db.snapshot().native_manifest_summary() {
            return Ok(summary
                .recent_events
                .into_iter()
                .map(|event| ManifestEvent {
                    collection: event.collection,
                    object_key: event.object_key,
                    kind: match event.kind.as_str() {
                        "insert" => crate::physical::ManifestEventKind::Insert,
                        "update" => crate::physical::ManifestEventKind::Update,
                        "remove" => crate::physical::ManifestEventKind::Remove,
                        _ => crate::physical::ManifestEventKind::Checkpoint,
                    },
                    block: crate::physical::BlockReference {
                        index: event.block_index,
                        checksum: event.block_checksum,
                    },
                    snapshot_min: event.snapshot_min,
                    snapshot_max: event.snapshot_max,
                })
                .collect());
        }
        Err(RedDBError::NotFound("physical metadata".to_string()))
    }

    pub fn manifest_events_filtered(
        &self,
        collection: Option<&str>,
        kind: Option<&str>,
        since_snapshot: Option<u64>,
    ) -> RedDBResult<Vec<ManifestEvent>> {
        let mut events = self.manifest_events()?;
        if let Some(collection) = collection {
            events.retain(|event| event.collection == collection);
        }
        if let Some(kind) = kind {
            let kind = normalize_graph_token(kind);
            events.retain(|event| {
                normalize_graph_token(match event.kind {
                    crate::physical::ManifestEventKind::Insert => "insert",
                    crate::physical::ManifestEventKind::Update => "update",
                    crate::physical::ManifestEventKind::Remove => "remove",
                    crate::physical::ManifestEventKind::Checkpoint => "checkpoint",
                }) == kind
            });
        }
        if let Some(since_snapshot) = since_snapshot {
            events.retain(|event| event.snapshot_min >= since_snapshot);
        }
        Ok(events)
    }

    pub fn collection_roots(&self) -> RedDBResult<std::collections::BTreeMap<String, u64>> {
        if let Some(metadata) = self.inner.db.snapshot().physical_metadata() {
            return Ok(metadata.superblock.collection_roots);
        }
        if let Some(state) = self.inner.db.snapshot().native_physical_state() {
            return Ok(state.collection_roots);
        }
        Err(RedDBError::NotFound("physical metadata".to_string()))
    }
}
