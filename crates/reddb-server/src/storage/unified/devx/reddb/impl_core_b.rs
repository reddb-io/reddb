use super::*;

macro_rules! diags {
    ($report:expr, $( $k:expr => $v:expr ),* $(,)?) => {{
        $( $report.diagnostics.insert(($k).into(), ($v).to_string()); )*
    }};
}

fn push_top_attention(
    report: &mut HealthReport,
    kind: &str,
    name: &str,
    score: impl ToString,
    reasons: &[String],
) {
    diags!(report,
        format!("catalog.top_attention_{kind}") => name,
        format!("catalog.top_attention_{kind}_score") => score,
        format!("catalog.top_attention_{kind}_reasons") => reasons.join(","),
    );
}

impl RedDB {
    pub fn health(&self) -> HealthReport {
        self.health_from_catalog(&self.catalog_model_snapshot())
    }

    pub(crate) fn health_from_catalog(
        &self,
        catalog_snapshot: &CatalogModelSnapshot,
    ) -> HealthReport {
        let mut report = match self.path() {
            Some(path) => storage_file_health(path),
            None => HealthReport::healthy().with_diagnostic("mode", "in-memory"),
        };
        let cc = consistency_report(catalog_snapshot);
        diags!(report,
            "collections" => self.collections().len(),
            "entities" => self.stats().total_entities,
            "catalog.declared_indexes" => cc.declared_index_count,
            "catalog.operational_indexes" => cc.operational_index_count,
            "catalog.declared_graph_projections" => cc.declared_graph_projection_count,
            "catalog.operational_graph_projections" => cc.operational_graph_projection_count,
            "catalog.declared_analytics_jobs" => cc.declared_analytics_job_count,
            "catalog.operational_analytics_jobs" => cc.operational_analytics_job_count,
            "catalog.missing_operational_indexes" => cc.missing_operational_indexes.len(),
            "catalog.undeclared_operational_indexes" => cc.undeclared_operational_indexes.len(),
            "catalog.missing_operational_graph_projections" => cc.missing_operational_graph_projections.len(),
            "catalog.undeclared_operational_graph_projections" => cc.undeclared_operational_graph_projections.len(),
            "catalog.missing_operational_analytics_jobs" => cc.missing_operational_analytics_jobs.len(),
            "catalog.undeclared_operational_analytics_jobs" => cc.undeclared_operational_analytics_jobs.len(),
        );
        if !cc.missing_operational_indexes.is_empty()
            || !cc.undeclared_operational_indexes.is_empty()
            || !cc.missing_operational_graph_projections.is_empty()
            || !cc.undeclared_operational_graph_projections.is_empty()
            || !cc.missing_operational_analytics_jobs.is_empty()
            || !cc.undeclared_operational_analytics_jobs.is_empty()
        {
            report.issue(
                "catalog_consistency",
                "declared and operational catalog state are diverging",
            );
        }
        let gp = &catalog_snapshot.graph_projection_statuses;
        let idx = &catalog_snapshot.index_statuses;
        let jobs = &catalog_snapshot.analytics_job_statuses;
        let cols = &catalog_snapshot.collections;
        let stale_graph_projections = gp.iter().filter(|s| s.lifecycle_state == "stale").count();
        let queryable_graph_projections = gp.iter().filter(|s| s.queryable).count();
        let graph_projections_requiring_rematerialization =
            gp.iter().filter(|s| s.requires_rematerialization).count();
        let graph_projections_rerun_required = gp.iter().filter(|s| s.rerun_required).count();
        let stale_indexes = idx.iter().filter(|s| s.lifecycle_state == "stale").count();
        let failed_indexes = idx.iter().filter(|s| s.lifecycle_state == "failed").count();
        let building_indexes = idx
            .iter()
            .filter(|s| s.lifecycle_state == "building")
            .count();
        let queryable_indexes = idx.iter().filter(|s| s.queryable).count();
        let indexes_requiring_rebuild = idx.iter().filter(|s| s.requires_rebuild).count();
        let stale_analytics_jobs = jobs.iter().filter(|s| s.lifecycle_state == "stale").count();
        let executable_analytics_jobs = jobs.iter().filter(|s| s.executable).count();
        let analytics_jobs_requiring_rerun = jobs.iter().filter(|s| s.requires_rerun).count();
        let analytics_job_dependency_drift = jobs
            .iter()
            .filter(|s| s.dependency_in_sync == Some(false))
            .count();
        let collections_requiring_attention = cols.iter().filter(|c| c.attention_required).count();
        let collections_in_sync = cols.iter().filter(|c| c.resources_in_sync).count();
        let attention_summary = crate::catalog::attention_summary(catalog_snapshot);
        let collection_attention = crate::catalog::collection_attention(catalog_snapshot);
        let index_attention = crate::catalog::index_attention(catalog_snapshot);
        let graph_projection_attention =
            crate::catalog::graph_projection_attention(catalog_snapshot);
        let analytics_job_attention = crate::catalog::analytics_job_attention(catalog_snapshot);
        diags!(report,
            "catalog.queryable_graph_projections" => queryable_graph_projections,
            "catalog.graph_projections_requiring_rematerialization" => graph_projections_requiring_rematerialization,
            "catalog.queryable_indexes" => queryable_indexes,
            "catalog.stale_indexes" => stale_indexes,
            "catalog.failed_indexes" => failed_indexes,
            "catalog.building_indexes" => building_indexes,
            "catalog.indexes_requiring_rebuild" => indexes_requiring_rebuild,
            "catalog.stale_graph_projections" => stale_graph_projections,
            "catalog.graph_projections_rerun_required" => graph_projections_rerun_required,
            "catalog.stale_analytics_jobs" => stale_analytics_jobs,
            "catalog.executable_analytics_jobs" => executable_analytics_jobs,
            "catalog.analytics_jobs_requiring_rerun" => analytics_jobs_requiring_rerun,
            "catalog.analytics_job_dependency_drift" => analytics_job_dependency_drift,
            "catalog.collections_in_sync" => collections_in_sync,
            "catalog.collections_requiring_attention" => collections_requiring_attention,
            "catalog.index_attention_items" => index_attention.len(),
            "catalog.graph_projection_attention_items" => graph_projection_attention.len(),
            "catalog.analytics_job_attention_items" => analytics_job_attention.len(),
            "retention.snapshots" => self.options.snapshot_retention,
            "retention.exports" => self.options.export_retention,
        );
        if let Some(c) = attention_summary.top_collection.as_ref() {
            push_top_attention(
                &mut report,
                "collection",
                &c.name,
                c.attention_score,
                &c.attention_reasons,
            );
        }
        if let Some(i) = attention_summary.top_index.as_ref() {
            push_top_attention(
                &mut report,
                "index",
                &i.name,
                i.attention_score,
                &i.attention_reasons,
            );
        }
        if let Some(p) = attention_summary.top_graph_projection.as_ref() {
            push_top_attention(
                &mut report,
                "graph_projection",
                &p.name,
                p.attention_score,
                &p.attention_reasons,
            );
        }
        if let Some(j) = attention_summary.top_analytics_job.as_ref() {
            push_top_attention(
                &mut report,
                "analytics_job",
                &j.id,
                j.attention_score,
                &j.attention_reasons,
            );
        }
        for c in &collection_attention {
            let prefix = format!("catalog.collection.{}", c.name);
            diags!(report,
                format!("{prefix}.resources_in_sync") => c.resources_in_sync,
                format!("{prefix}.queryable_indexes") => c.queryable_index_count,
                format!("{prefix}.indexes_requiring_rebuild") => c.indexes_requiring_rebuild_count,
                format!("{prefix}.queryable_graph_projections") => c.queryable_graph_projection_count,
                format!("{prefix}.graph_projections_requiring_rematerialization") => c.graph_projections_requiring_rematerialization_count,
                format!("{prefix}.executable_analytics_jobs") => c.executable_analytics_job_count,
                format!("{prefix}.analytics_jobs_requiring_rerun") => c.analytics_jobs_requiring_rerun_count,
            );
        }
        let catalog_issues = [
            (
                stale_indexes > 0 || failed_indexes > 0 || indexes_requiring_rebuild > 0,
                "catalog_indexes",
                "one or more indexes are stale, failed, or require rebuild before they are safely queryable",
            ),
            (
                graph_projections_requiring_rematerialization > 0,
                "catalog_graph_projection_readiness",
                "one or more graph projections require rematerialization before they are safely queryable",
            ),
            (
                stale_graph_projections > 0,
                "catalog_graph_projections",
                "one or more graph projections are stale and require rematerialization",
            ),
            (
                graph_projections_rerun_required > 0,
                "catalog_projection_dependencies",
                "one or more graph projections require dependent analytics jobs to be rerun",
            ),
            (
                stale_analytics_jobs > 0 || analytics_job_dependency_drift > 0,
                "catalog_analytics_jobs",
                "one or more analytics jobs are stale or have projection dependency drift",
            ),
            (
                analytics_jobs_requiring_rerun > 0,
                "catalog_analytics_job_readiness",
                "one or more analytics jobs require rerun before they should be treated as current",
            ),
            (
                collections_requiring_attention > 0,
                "catalog_collection_readiness",
                "one or more collections require operational attention due to drift, rebuild, rematerialization, or analytics rerun state",
            ),
        ];
        for (cond, component, msg) in catalog_issues {
            if cond {
                report.issue(component, msg);
            }
        }
        if let Some(path) = self.path() {
            let metadata_for_native = self.physical_metadata();
            if let Some(native_state) = self.native_physical_state() {
                let n = native_state.header;
                diags!(report,
                    "native_header.sequence" => n.sequence,
                    "native_header.format_version" => n.format_version,
                    "native_header.manifest_root" => n.manifest_root,
                    "native_header.manifest_oldest_root" => n.manifest_oldest_root,
                    "native_header.free_set_root" => n.free_set_root,
                    "native_header.manifest_page" => n.manifest_page,
                    "native_header.manifest_checksum" => n.manifest_checksum,
                    "native_header.collection_roots_page" => n.collection_roots_page,
                    "native_header.collection_roots_checksum" => n.collection_roots_checksum,
                    "native_header.collection_root_count" => n.collection_root_count,
                    "native_header.snapshot_count" => n.snapshot_count,
                    "native_header.index_count" => n.index_count,
                    "native_header.catalog_collection_count" => n.catalog_collection_count,
                    "native_header.catalog_total_entities" => n.catalog_total_entities,
                    "native_header.export_count" => n.export_count,
                    "native_header.graph_projection_count" => n.graph_projection_count,
                    "native_header.analytics_job_count" => n.analytics_job_count,
                    "native_header.manifest_event_count" => n.manifest_event_count,
                    "native_header.registry_page" => n.registry_page,
                    "native_header.registry_checksum" => n.registry_checksum,
                    "native_header.recovery_page" => n.recovery_page,
                    "native_header.recovery_checksum" => n.recovery_checksum,
                    "native_header.catalog_page" => n.catalog_page,
                    "native_header.catalog_checksum" => n.catalog_checksum,
                    "native_header.metadata_state_page" => n.metadata_state_page,
                    "native_header.metadata_state_checksum" => n.metadata_state_checksum,
                    "native_header.vector_artifact_page" => n.vector_artifact_page,
                    "native_header.vector_artifact_checksum" => n.vector_artifact_checksum,
                    "native_collection_roots.entries" => native_state.collection_roots.len(),
                );
                if let Some(vector_artifact_pages) = native_state.vector_artifact_pages.as_ref() {
                    // Health checks inspect metadata only. Full artifact
                    // decoding belongs to explicit inspection/warmup, where
                    // its payload-sized memory and I/O cost is requested.
                    diags!(report,
                        "native_vector_artifacts.page_count" => vector_artifact_pages.len(),
                        "native_vector_artifacts.validation_scope" => "metadata-only",
                    );
                    if let Some(registry) = native_state.registry.as_ref() {
                        let descriptors_match = registry.vector_artifacts.iter().all(|artifact| {
                            vector_artifact_pages.iter().any(|page| {
                                page.collection == artifact.collection
                                    && page.artifact_kind == artifact.artifact_kind
                                    && page.byte_len == artifact.serialized_bytes
                                    && page.checksum == artifact.checksum
                            })
                        });
                        if !descriptors_match
                            || (registry.vector_artifacts_complete
                                && vector_artifact_pages.len()
                                    != registry.vector_artifact_count as usize)
                        {
                            report.issue(
                                "native_vector_artifacts",
                                "native artifact descriptors diverge from the registry",
                            );
                        }
                    }
                } else if n.vector_artifact_page != 0 {
                    report.issue(
                        "native_vector_artifacts",
                        "native artifact descriptors could not be read",
                    );
                }
                if let Some(metadata) = metadata_for_native.as_ref() {
                    if native_state.collection_roots != metadata.superblock.collection_roots {
                        report.issue(
                            "native_collection_roots",
                            "native collection roots diverge from physical metadata",
                        );
                    }
                }
                if let Some(r) = native_state.registry.as_ref() {
                    diags!(report,
                        "native_registry.collection_count" => r.collection_count,
                        "native_registry.index_count" => r.index_count,
                        "native_registry.graph_projection_count" => r.graph_projection_count,
                        "native_registry.analytics_job_count" => r.analytics_job_count,
                        "native_registry.vector_artifact_count" => r.vector_artifact_count,
                        "native_registry.collection_sample_count" => r.collection_names.len(),
                        "native_registry.collections_complete" => r.collections_complete,
                        "native_registry.omitted_collection_count" => r.omitted_collection_count,
                        "native_registry.index_sample_count" => r.indexes.len(),
                        "native_registry.indexes_complete" => r.indexes_complete,
                        "native_registry.omitted_index_count" => r.omitted_index_count,
                        "native_registry.graph_projection_sample_count" => r.graph_projections.len(),
                        "native_registry.graph_projections_complete" => r.graph_projections_complete,
                        "native_registry.omitted_graph_projection_count" => r.omitted_graph_projection_count,
                        "native_registry.analytics_job_sample_count" => r.analytics_jobs.len(),
                        "native_registry.analytics_jobs_complete" => r.analytics_jobs_complete,
                        "native_registry.vector_artifacts_complete" => r.vector_artifacts_complete,
                        "native_registry.omitted_analytics_job_count" => r.omitted_analytics_job_count,
                        "native_registry.omitted_vector_artifact_count" => r.omitted_vector_artifact_count,
                    );
                    if let Some(metadata) = metadata_for_native.as_ref() {
                        let expected_registry = self.native_registry_summary_from_metadata(
                            metadata,
                            &r.vector_artifacts,
                            r.vector_artifact_count as usize,
                        );
                        if *r != expected_registry {
                            report.issue(
                                "native_registry",
                                "native registry summary diverges from physical metadata",
                            );
                        }
                    }
                }
                if let Some(c) = native_state.catalog.as_ref() {
                    diags!(report,
                        "native_catalog.collection_count" => c.collection_count,
                        "native_catalog.total_entities" => c.total_entities,
                        "native_catalog.collection_sample_count" => c.collections.len(),
                        "native_catalog.collections_complete" => c.collections_complete,
                        "native_catalog.omitted_collection_count" => c.omitted_collection_count,
                    );
                    if let Some(metadata) = metadata_for_native.as_ref() {
                        if *c != Self::native_catalog_summary_from_metadata(metadata) {
                            report.issue(
                                "native_catalog",
                                "native catalog summary diverges from physical metadata",
                            );
                        }
                    }
                }
                if let Some(ms) = native_state.metadata_state.as_ref() {
                    diags!(report,
                        "native_metadata_state.protocol_version" => &ms.protocol_version,
                        "native_metadata_state.generated_at_unix_ms" => ms.generated_at_unix_ms,
                        "native_metadata_state.last_loaded_from" => ms.last_loaded_from.as_deref().unwrap_or("null"),
                        "native_metadata_state.last_healed_at_unix_ms" => ms
                            .last_healed_at_unix_ms
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| "null".to_string()),
                    );
                    if let Some(metadata) = metadata_for_native.as_ref() {
                        if ms != &Self::native_metadata_state_summary_from_metadata(metadata) {
                            report.issue(
                                "native_metadata_state",
                                "native metadata state summary diverges from physical metadata",
                            );
                        }
                    }
                }
                let bootstrap_ready = Self::native_state_is_bootstrap_complete(&native_state);
                diags!(report, "native_bootstrap.ready" => bootstrap_ready);
                if !bootstrap_ready && metadata_for_native.is_none() {
                    report.issue(
                        "native_bootstrap",
                        "native physical publication is partial and cannot rebuild physical metadata without a sidecar",
                    );
                }
                if let Some(rec) = native_state.recovery.as_ref() {
                    diags!(report,
                        "native_recovery.snapshot_count" => rec.snapshot_count,
                        "native_recovery.export_count" => rec.export_count,
                        "native_recovery.snapshot_sample_count" => rec.snapshots.len(),
                        "native_recovery.snapshots_complete" => rec.snapshots_complete,
                        "native_recovery.omitted_snapshot_count" => rec.omitted_snapshot_count,
                        "native_recovery.export_sample_count" => rec.exports.len(),
                        "native_recovery.exports_complete" => rec.exports_complete,
                        "native_recovery.omitted_export_count" => rec.omitted_export_count,
                    );
                    if let Some(metadata) = metadata_for_native.as_ref() {
                        if *rec != Self::native_recovery_summary_from_metadata(metadata) {
                            report.issue(
                                "native_recovery",
                                "native recovery summary diverges from physical metadata",
                            );
                        }
                    }
                }
                if let Some(m) = native_state.manifest.as_ref() {
                    diags!(report,
                        "native_manifest.sequence" => m.sequence,
                        "native_manifest.event_count" => m.event_count,
                        "native_manifest.events_complete" => m.events_complete,
                        "native_manifest.omitted_event_count" => m.omitted_event_count,
                        "native_manifest.sample_count" => m.recent_events.len(),
                    );
                    if let Some(metadata) = metadata_for_native.as_ref() {
                        if m.event_count != metadata.manifest_events.len() as u32 {
                            report.issue(
                                "native_manifest",
                                "native manifest summary diverges from physical metadata",
                            );
                        }
                    }
                }
            } else if self.store.physical_file_header().is_some() {
                report.issue(
                    "native_state",
                    "native physical state is not fully readable from the paged file",
                );
            }
            let metadata_path = PhysicalMetadataFile::metadata_path_for(path);
            let metadata_binary_path = PhysicalMetadataFile::metadata_binary_path_for(path);
            diags!(report,
                "metadata.path" => metadata_path.display(),
                "metadata.binary_path" => metadata_binary_path.display(),
                "metadata.exists" => metadata_path.exists(),
                "metadata.binary_exists" => metadata_binary_path.exists(),
            );
            if let Some(preference) = self.physical_metadata_preference() {
                diags!(report, "metadata.preference" => preference);
            }
            if let Ok(metadata) = self.load_or_bootstrap_physical_metadata(false) {
                let journal_count = PhysicalMetadataFile::journal_paths_for_data_path(path)
                    .map(|paths| paths.len())
                    .unwrap_or(0);
                diags!(report,
                    "metadata.loaded_from" => self.physical_metadata_preference().unwrap_or("unknown"),
                    "metadata.journal_entries" => journal_count,
                    "metadata.last_loaded_from" => metadata.last_loaded_from.as_deref().unwrap_or("unknown"),
                    "metadata.last_healed_at_unix_ms" => metadata
                        .last_healed_at_unix_ms
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "null".to_string()),
                    "metadata.sequence" => metadata.superblock.sequence,
                    "metadata.snapshots" => metadata.snapshots.len(),
                    "metadata.indexes" => metadata.indexes.len(),
                    "metadata.exports" => metadata.exports.len(),
                    "metadata.collection_roots" => metadata.superblock.collection_roots.len(),
                    "metadata.manifest_events" => metadata.manifest_events.len(),
                    "metadata.graph_projections" => metadata.graph_projections.len(),
                    "metadata.analytics_jobs" => metadata.analytics_jobs.len(),
                    "metadata.tree_definitions" => metadata.tree_definitions.len(),
                );
                if let Some(native) = self.store.physical_file_header() {
                    let inspection =
                        Self::inspect_native_header_against_metadata(native, &metadata);
                    let policy = Self::repair_policy_for_inspection(&inspection);
                    let policy_name = match policy {
                        NativeHeaderRepairPolicy::InSync => "in_sync",
                        NativeHeaderRepairPolicy::RepairNativeFromMetadata => {
                            "repair_native_from_metadata"
                        }
                        NativeHeaderRepairPolicy::NativeAheadOfMetadata => {
                            "native_ahead_of_metadata"
                        }
                    };
                    diags!(report,
                        "native_header.matches_metadata" => inspection.consistent,
                        "native_header.repair_policy" => policy_name,
                    );
                    if !inspection.consistent {
                        let detail = match policy {
                            NativeHeaderRepairPolicy::RepairNativeFromMetadata => {
                                Some("repairable from metadata")
                            }
                            NativeHeaderRepairPolicy::NativeAheadOfMetadata => {
                                Some("native header appears ahead of metadata")
                            }
                            NativeHeaderRepairPolicy::InSync => None,
                        };
                        if let Some(detail) = detail {
                            report.issue(
                                "native_header",
                                format!(
                                    "native header diverges from physical metadata on {} field(s); {detail}",
                                    inspection.mismatches.len()
                                ),
                            );
                        }
                        for mismatch in inspection.mismatches {
                            diags!(report,
                                format!("native_header.mismatch.{}", mismatch.field) =>
                                    format!("native={} expected={}", mismatch.native, mismatch.expected),
                            );
                        }
                    }
                }
            } else if self.options.mode == StorageMode::Persistent
                && !(self.options.storage_profile.deploy_profile
                    == crate::storage::DeployProfile::Embedded
                    && self.options.storage_profile.packaging
                        == crate::storage::StoragePackaging::SingleFile)
            {
                report.issue("metadata", "physical metadata is missing or unreadable");
            }
        }
        report.with_diagnostic("paged_mode", self.paged_mode.to_string())
    }
}
