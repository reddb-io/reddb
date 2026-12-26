use super::*;

/// Expired points that leave with one write to the log.
const RETENTION_ROWS_PER_WRITE: usize = 1024;

#[derive(Debug, Clone)]
struct MetricsRetentionRollupPolicy {
    target: String,
    aggregation: String,
    bucket_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MetricsRollupKey {
    metric: String,
    bucket_ns: u64,
    tags: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
struct MetricsRollupAccumulator {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
}

impl MetricsRollupAccumulator {
    fn new(value: f64) -> Self {
        Self {
            count: 1,
            sum: value,
            min: value,
            max: value,
        }
    }

    fn push(&mut self, value: f64) {
        self.count = self.count.saturating_add(1);
        self.sum += value;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    fn value(&self, aggregation: &str) -> f64 {
        match aggregation {
            "sum" => self.sum,
            "min" => self.min,
            "max" => self.max,
            "count" => self.count as f64,
            _ => self.sum / self.count.max(1) as f64,
        }
    }
}

fn metrics_rollup_policies_for_retention(
    contract: &crate::physical::CollectionContract,
) -> Vec<MetricsRetentionRollupPolicy> {
    contract
        .metrics_rollup_policies
        .iter()
        .filter_map(|spec| {
            let parsed = crate::storage::timeseries::retention::DownsamplePolicy::parse(spec)?;
            if parsed.source != "raw"
                || !matches!(
                    parsed.aggregation.as_str(),
                    "avg" | "sum" | "min" | "max" | "count"
                )
            {
                return None;
            }
            Some(MetricsRetentionRollupPolicy {
                target: parsed.target,
                aggregation: parsed.aggregation,
                bucket_ns: parsed.bucket_ns,
            })
        })
        .collect()
}

fn metrics_rollup_collection_for_retention(raw_collection: &str, target: &str) -> String {
    let sanitized = target
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>();
    format!("red_metrics_rollup_{raw_collection}_{sanitized}")
}

impl RedDBRuntime {
    pub fn create_export(&self, name: impl Into<String>) -> RedDBResult<ExportDescriptor> {
        self.inner
            .db
            .snapshot()
            .create_named_export(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn graph_projections(&self) -> RedDBResult<Vec<PhysicalGraphProjection>> {
        Ok(self.inner.db.snapshot().declared_graph_projections())
    }

    pub fn operational_graph_projections(&self) -> Vec<PhysicalGraphProjection> {
        self.inner.db.snapshot().operational_graph_projections()
    }

    pub fn graph_projection_named(&self, name: &str) -> RedDBResult<RuntimeGraphProjection> {
        let status = self
            .graph_projection_statuses()
            .into_iter()
            .find(|status| status.name == name)
            .ok_or_else(|| RedDBError::NotFound(name.to_string()))?;
        if !status.declared {
            return Err(RedDBError::Catalog(format!(
                "graph projection '{name}' is not declared"
            )));
        }
        if !status.operational {
            return Err(RedDBError::Catalog(format!(
                "graph projection '{name}' is declared but not operationally materialized"
            )));
        }
        if status.lifecycle_state == "stale" {
            return Err(RedDBError::Catalog(format!(
                "graph projection '{name}' is stale and must be rematerialized before use"
            )));
        }
        let projection = self
            .operational_graph_projections()
            .into_iter()
            .find(|projection| projection.name == name)
            .ok_or_else(|| RedDBError::NotFound(name.to_string()))?;
        Ok(RuntimeGraphProjection {
            node_labels: (!projection.node_labels.is_empty()).then_some(projection.node_labels),
            node_types: (!projection.node_types.is_empty()).then_some(projection.node_types),
            edge_labels: (!projection.edge_labels.is_empty()).then_some(projection.edge_labels),
        })
    }

    pub fn save_graph_projection(
        &self,
        name: impl Into<String>,
        projection: RuntimeGraphProjection,
        source: Option<String>,
    ) -> RedDBResult<PhysicalGraphProjection> {
        self.inner
            .db
            .snapshot()
            .save_graph_projection(
                name,
                projection.node_labels.unwrap_or_default(),
                projection.node_types.unwrap_or_default(),
                projection.edge_labels.unwrap_or_default(),
                source.unwrap_or_else(|| "runtime".to_string()),
            )
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn materialize_graph_projection(&self, name: &str) -> RedDBResult<PhysicalGraphProjection> {
        self.inner
            .db
            .snapshot()
            .materialize_graph_projection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()))
    }

    pub fn mark_graph_projection_materializing(
        &self,
        name: &str,
    ) -> RedDBResult<PhysicalGraphProjection> {
        self.inner
            .db
            .snapshot()
            .mark_graph_projection_materializing(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()))
    }

    pub fn fail_graph_projection(&self, name: &str) -> RedDBResult<PhysicalGraphProjection> {
        self.inner
            .db
            .snapshot()
            .fail_graph_projection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()))
    }

    pub fn mark_graph_projection_stale(&self, name: &str) -> RedDBResult<PhysicalGraphProjection> {
        self.inner
            .db
            .snapshot()
            .mark_graph_projection_stale(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()))
    }

    pub fn analytics_jobs(&self) -> RedDBResult<Vec<PhysicalAnalyticsJob>> {
        Ok(self.inner.db.snapshot().declared_analytics_jobs())
    }

    pub fn operational_analytics_jobs(&self) -> Vec<PhysicalAnalyticsJob> {
        self.inner.db.snapshot().operational_analytics_jobs()
    }

    pub fn save_analytics_job(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        self.inner
            .db
            .snapshot()
            .save_analytics_job(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn start_analytics_job(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        if let Some(projection_name) = projection_name.as_deref() {
            let status = self
                .graph_projection_statuses()
                .into_iter()
                .find(|status| status.name == projection_name)
                .ok_or_else(|| RedDBError::NotFound(projection_name.to_string()))?;
            if !status.declared {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is not declared"
                )));
            }
            if !status.operational {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is declared but not operationally materialized"
                )));
            }
            if status.lifecycle_state == "stale" {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is stale and must be rematerialized before analytics jobs can start against it"
                )));
            }
        }
        self.inner
            .db
            .snapshot()
            .start_analytics_job(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn queue_analytics_job(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        if let Some(projection_name) = projection_name.as_deref() {
            let status = self
                .graph_projection_statuses()
                .into_iter()
                .find(|status| status.name == projection_name)
                .ok_or_else(|| RedDBError::NotFound(projection_name.to_string()))?;
            if !status.declared {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is not declared"
                )));
            }
            if !status.operational {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is declared but not operationally materialized"
                )));
            }
            if status.lifecycle_state == "stale" {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is stale and must be rematerialized before analytics jobs can be queued against it"
                )));
            }
        }
        self.inner
            .db
            .snapshot()
            .queue_analytics_job(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn fail_analytics_job(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        self.inner
            .db
            .snapshot()
            .fail_analytics_job(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn mark_analytics_job_stale(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        self.inner
            .db
            .snapshot()
            .mark_analytics_job_stale(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn complete_analytics_job(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        self.inner
            .db
            .snapshot()
            .record_analytics_job(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn record_analytics_job(
        &self,
        kind: impl Into<String>,
        projection_name: Option<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> RedDBResult<PhysicalAnalyticsJob> {
        if let Some(projection_name) = projection_name.as_deref() {
            let status = self
                .graph_projection_statuses()
                .into_iter()
                .find(|status| status.name == projection_name)
                .ok_or_else(|| RedDBError::NotFound(projection_name.to_string()))?;
            if !status.declared {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is not declared"
                )));
            }
            if !status.operational {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is declared but not operationally materialized"
                )));
            }
            if status.lifecycle_state == "stale" {
                return Err(RedDBError::Catalog(format!(
                    "graph projection '{projection_name}' is stale and must be rematerialized before analytics jobs can complete against it"
                )));
            }
        }
        self.inner
            .db
            .snapshot()
            .record_analytics_job(kind, projection_name, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn resolve_graph_projection(
        &self,
        projection_name: Option<&str>,
        inline: Option<RuntimeGraphProjection>,
    ) -> RedDBResult<Option<RuntimeGraphProjection>> {
        let named = match projection_name {
            Some(name) => Some(self.graph_projection_named(name)?),
            None => None,
        };
        Ok(merge_runtime_projection(named, inline))
    }

    pub fn apply_retention_policy(&self) -> RedDBResult<()> {
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Maintenance)?;
        self.sweep_retention_tick(crate::runtime::retention_sweeper::DEFAULT_SWEEPER_BATCH);
        self.sweep_individual_ttl_tick(crate::runtime::retention_sweeper::DEFAULT_SWEEPER_BATCH);
        self.inner
            .db
            .snapshot()
            .enforce_retention_policy()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.enforce_metrics_raw_retention()?;
        self.invalidate_result_cache();
        Ok(())
    }

    fn enforce_metrics_raw_retention(&self) -> RedDBResult<()> {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let store = self.inner.db.snapshot().store();

        for contract in self
            .inner
            .db
            .snapshot()
            .collection_contracts()
            .into_iter()
            .filter(|contract| contract.declared_model == crate::catalog::CollectionModel::METRICS)
        {
            let Some(raw_retention_ms) = contract.metrics_raw_retention_ms else {
                continue;
            };
            if self.vcs_is_versioned(&contract.name)? {
                // A raw point may still belong to a branch or pinned commit.
                // Shared rollup retention cannot reclaim its native history.
                continue;
            }
            let cutoff_ns = now_ns.saturating_sub(raw_retention_ms.saturating_mul(1_000_000));
            let Some(manager) = store.get_collection(&contract.name) else {
                continue;
            };
            let expired = manager.query_all(|entity| match &entity.data {
                crate::storage::EntityData::TimeSeries(point) => point.timestamp_ns < cutoff_ns,
                _ => false,
            });
            self.materialize_metrics_rollups_for_retention(&contract, &expired)?;
            let expired: Vec<_> = expired.iter().map(|entity| entity.id).collect();
            for ids in expired.chunks(RETENTION_ROWS_PER_WRITE) {
                let (removed, records) = self.remove_rows(&contract.name, "entity", ids)?;
                for id in &removed {
                    store.context_index().remove_entity(*id);
                }
                self.announce_removed_rows(&contract.name, "entity", &removed, records)?;
            }
            // Also retry projection cleanup if a prior sweep already removed the rows.
            self.prune_expired_sealed_timeseries(&contract.name, cutoff_ns)?;
        }

        Ok(())
    }

    fn materialize_metrics_rollups_for_retention(
        &self,
        contract: &crate::physical::CollectionContract,
        raw_points: &[crate::storage::UnifiedEntity],
    ) -> RedDBResult<()> {
        if raw_points.is_empty() {
            return Ok(());
        }
        let policies = metrics_rollup_policies_for_retention(contract);
        if policies.is_empty() {
            return Ok(());
        }

        let store = self.inner.db.snapshot().store();
        for policy in policies {
            let rollup_collection =
                metrics_rollup_collection_for_retention(&contract.name, &policy.target);
            if store.get_collection(&rollup_collection).is_none() {
                crate::runtime::ddl::polymorphic_resolver::create_if_missing(
                    &self.inner.db.snapshot(),
                    &rollup_collection,
                    crate::catalog::CollectionModel::TIME_SERIES,
                )?;
            }

            let mut buckets = BTreeMap::<MetricsRollupKey, MetricsRollupAccumulator>::new();
            for entity in raw_points {
                let crate::storage::EntityData::TimeSeries(point) = &entity.data else {
                    continue;
                };
                if !point.value.is_finite() {
                    continue;
                }
                let bucket_ns = (point.timestamp_ns / policy.bucket_ns) * policy.bucket_ns;
                let mut tags = point
                    .tags
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect::<Vec<_>>();
                tags.sort();
                let key = MetricsRollupKey {
                    metric: point.metric.clone(),
                    bucket_ns,
                    tags,
                };
                buckets
                    .entry(key)
                    .and_modify(|acc| acc.push(point.value))
                    .or_insert_with(|| MetricsRollupAccumulator::new(point.value));
            }

            for (key, accumulator) in buckets {
                let tags = key.tags.into_iter().collect::<HashMap<_, _>>();
                if let Some(manager) = store.get_collection(&rollup_collection) {
                    for entity in manager.query_all(|entity| match &entity.data {
                        crate::storage::EntityData::TimeSeries(point) => {
                            point.metric == key.metric
                                && point.timestamp_ns == key.bucket_ns
                                && point.tags == tags
                        }
                        _ => false,
                    }) {
                        store
                            .delete(&rollup_collection, entity.id)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    }
                }

                let entity = crate::storage::UnifiedEntity::new(
                    crate::storage::EntityId::new(0),
                    crate::storage::EntityKind::TimeSeriesPoint(Box::new(
                        crate::storage::TimeSeriesPointKind {
                            series: rollup_collection.clone(),
                            metric: key.metric.clone(),
                        },
                    )),
                    crate::storage::EntityData::TimeSeries(Box::new(
                        crate::storage::TimeSeriesData {
                            metric: key.metric,
                            timestamp_ns: key.bucket_ns,
                            value: accumulator.value(&policy.aggregation),
                            tags,
                            // Rollup outputs keep tags inline; they do not intern
                            // through the series dictionary.
                            series_id: None,
                            fields: std::collections::HashMap::new(),
                        },
                    )),
                );
                store
                    .insert_auto(&rollup_collection, entity)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }

        Ok(())
    }

    pub fn indexes(&self) -> Vec<crate::PhysicalIndexState> {
        self.inner.db.snapshot().operational_indexes()
    }

    pub fn declared_indexes(&self) -> Vec<crate::PhysicalIndexState> {
        self.inner.db.snapshot().declared_indexes()
    }

    pub fn declared_indexes_for_collection(
        &self,
        collection: &str,
    ) -> Vec<crate::PhysicalIndexState> {
        self.inner
            .db
            .snapshot()
            .declared_indexes()
            .into_iter()
            .filter(|index| index.collection.as_deref() == Some(collection))
            .collect()
    }

    pub fn index_statuses(&self) -> Vec<crate::catalog::CatalogIndexStatus> {
        self.inner.db.snapshot().index_statuses()
    }

    pub fn graph_projection_statuses(&self) -> Vec<crate::catalog::CatalogGraphProjectionStatus> {
        self.inner
            .db
            .snapshot()
            .catalog_model_snapshot()
            .graph_projection_statuses
    }

    pub fn analytics_job_statuses(&self) -> Vec<crate::catalog::CatalogAnalyticsJobStatus> {
        self.inner
            .db
            .snapshot()
            .catalog_model_snapshot()
            .analytics_job_statuses
    }

    pub fn indexes_for_collection(&self, collection: &str) -> Vec<crate::PhysicalIndexState> {
        self.inner
            .db
            .snapshot()
            .operational_indexes()
            .into_iter()
            .filter(|index| index.collection.as_deref() == Some(collection))
            .collect()
    }

    pub fn set_index_enabled(
        &self,
        name: &str,
        enabled: bool,
    ) -> RedDBResult<crate::PhysicalIndexState> {
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Maintenance)?;
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        self.close_runtime_index_gate(name);
        let result = self
            .inner
            .db
            .snapshot()
            .set_index_enabled(name, enabled)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn mark_index_building(&self, name: &str) -> RedDBResult<crate::PhysicalIndexState> {
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        self.close_runtime_index_gate(name);
        let result = self
            .inner
            .db
            .snapshot()
            .mark_index_building(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn fail_index(&self, name: &str) -> RedDBResult<crate::PhysicalIndexState> {
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        self.close_runtime_index_gate(name);
        let result = self
            .inner
            .db
            .snapshot()
            .fail_index(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn mark_index_stale(&self, name: &str) -> RedDBResult<crate::PhysicalIndexState> {
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        self.close_runtime_index_gate(name);
        let result = self
            .inner
            .db
            .snapshot()
            .mark_index_stale(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn mark_index_ready(&self, name: &str) -> RedDBResult<crate::PhysicalIndexState> {
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        self.close_runtime_index_gate(name);
        let result = self
            .inner
            .db
            .snapshot()
            .mark_index_ready(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn warmup_index_with_lifecycle(
        &self,
        name: &str,
    ) -> RedDBResult<crate::PhysicalIndexState> {
        self.mark_index_building(name)?;
        match self.warmup_index(name) {
            Ok(index) => Ok(index),
            Err(err) => {
                let _ = self.fail_index(name);
                Err(err)
            }
        }
    }

    pub fn warmup_index(&self, name: &str) -> RedDBResult<crate::PhysicalIndexState> {
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        self.close_runtime_index_gate(name);
        let result = self
            .inner
            .db
            .snapshot()
            .warmup_index(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
            .ok_or_else(|| RedDBError::NotFound(name.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn rebuild_indexes(
        &self,
        collection: Option<&str>,
    ) -> RedDBResult<Vec<crate::PhysicalIndexState>> {
        let _lifecycle = self.inner.index_store.lifecycle_transition();
        match collection {
            Some(collection) => self
                .inner
                .index_store
                .mark_collection_non_queryable(collection),
            None => {
                for collection in self
                    .declared_indexes()
                    .into_iter()
                    .filter_map(|index| index.collection)
                {
                    self.inner
                        .index_store
                        .mark_collection_non_queryable(&collection);
                }
            }
        }
        self.invalidate_plan_cache();
        self.invalidate_result_cache();
        let result = self
            .inner
            .db
            .snapshot()
            .rebuild_index_registry(collection)
            .map_err(|err| RedDBError::Internal(err.to_string()));
        self.refresh_runtime_index_queryability();
        result
    }

    pub fn rebuild_indexes_with_lifecycle(
        &self,
        collection: Option<&str>,
    ) -> RedDBResult<Vec<crate::PhysicalIndexState>> {
        let target_names: Vec<String> = match collection {
            Some(collection) => self
                .declared_indexes_for_collection(collection)
                .into_iter()
                .map(|index| index.name)
                .collect(),
            None => self
                .declared_indexes()
                .into_iter()
                .map(|index| index.name)
                .collect(),
        };

        let mut marked_building = Vec::new();
        for name in target_names {
            if self.mark_index_building(&name).is_ok() {
                marked_building.push(name);
            }
        }

        match self.rebuild_indexes(collection) {
            Ok(indexes) => Ok(indexes),
            Err(err) => {
                for name in marked_building {
                    let _ = self.fail_index(&name);
                }
                Err(err)
            }
        }
    }
}
