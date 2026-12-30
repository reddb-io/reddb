//! Time-series DDL execution

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::*;
use crate::storage::timeseries::chunk::{ts_clock_count_enabled, ClockScheduleProof};
use crate::storage::timeseries::hypertable::{SealedColumnBlock, SqlProjection};
use crate::storage::timeseries::DEFAULT_TIMESERIES_CHUNK_INTERVAL_NS;
use reddb_file::physical_metadata::{ProjectionSeal, SealedValueTypes};

const TIMESERIES_META_COLLECTION: &str = "red.timeseries.meta";
pub(super) const TIMESERIES_SERIES_COLLECTION: &str = "red.timeseries.series";
const TIMESERIES_TAG_INDEX_COLLECTION: &str = "red.timeseries.tag_index";
const TIMESERIES_MAX_SERIES_GLOBAL_CONFIG: &str = "storage.time_series.max_series_per_collection";
const DEFAULT_TIMESERIES_MAX_SERIES_PER_COLLECTION: usize = 1_000_000;

#[cfg(test)]
thread_local! {
    static REVALIDATE_SEALED_PROJECTIONS_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static VERIFIED_PROJECTION_FULL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TIME_BLOCK_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many values wait in memory while the rows are sorted into time blocks,
/// 16 bytes each. A single block may have more.
const TIME_BLOCK_BUFFER_POINTS: usize = 1 << 20;

#[derive(Clone, Copy)]
pub(super) enum ProjectionRefresh {
    Reopen,
    Checkpoint,
}

#[cfg(test)]
pub(super) fn revalidate_sealed_projections_calls_for_test() -> u64 {
    REVALIDATE_SEALED_PROJECTIONS_CALLS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn verified_projection_full_scans_for_test() -> u64 {
    VERIFIED_PROJECTION_FULL_SCANS.with(std::cell::Cell::get)
}

/// Sorting a block can reorder additions. Prove that every subset sum is
/// exact by bounding the absolute sum in common power-of-two units.
struct ExactSumBound {
    scale: f64,
    units: f64,
    types: Option<SealedValueTypes>,
}

impl ExactSumBound {
    fn new() -> Self {
        Self {
            scale: 1.0,
            units: 0.0,
            types: None,
        }
    }

    fn include(&mut self, value: &Value) -> bool {
        self.include_type(value);
        field_as_f64(value).is_some_and(|value| self.include_number(value))
    }

    fn include_type(&mut self, value: &Value) {
        let types = match value {
            Value::Float(_) => SealedValueTypes::Floats,
            _ => SealedValueTypes::Integers,
        };
        self.types = match self.types {
            Some(seen) if seen != types => Some(SealedValueTypes::Mixed),
            _ => Some(types),
        };
    }

    fn types(&self) -> SealedValueTypes {
        self.types.unwrap_or(SealedValueTypes::Mixed)
    }

    fn include_number(&mut self, value: f64) -> bool {
        if !value.is_finite() {
            return false;
        }
        let mut scaled = value.abs() * self.scale;
        while scaled.fract() != 0.0 {
            if self.scale >= (1u64 << 53) as f64 {
                return false;
            }
            self.scale *= 2.0;
            scaled *= 2.0;
            self.units *= 2.0;
        }
        // 2^53 itself is out: larger whole numbers are rounded to it.
        if scaled >= (1u64 << 53) as f64 - self.units {
            return false;
        }
        self.units += scaled;
        true
    }
}

#[derive(Default)]
struct SealHypertableChunksOutcome {
    chunks_sealed: usize,
    columnar_chunks_sealed: usize,
}

impl RedDBRuntime {
    pub fn execute_create_timeseries(
        &self,
        raw_query: &str,
        query: &CreateTimeSeriesQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if super::impl_ddl::is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        for spec in &query.downsample_policies {
            crate::storage::timeseries::retention::DownsamplePolicy::parse(spec).ok_or_else(
                || RedDBError::Query(format!("invalid downsample policy '{}'", spec)),
            )?;
        }

        let store = self.inner.db.snapshot().store();
        let exists = store.get_collection(&query.name).is_some();
        if exists {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("timeseries '{}' already exists", query.name),
                    "create",
                ));
            }
            return Err(RedDBError::Query(format!(
                "timeseries '{}' already exists",
                query.name
            )));
        }
        self.refuse_name_of_a_view(&query.name)?;
        store
            .create_collection(&query.name)
            .map_err(|e| RedDBError::Internal(e.to_string()))?;
        if let Some(ttl_ms) = query.retention_ms {
            self.inner
                .db
                .snapshot()
                .set_collection_default_ttl_ms(&query.name, ttl_ms);
        }
        // CREATE HYPERTABLE declares the collection as a Table so
        // INSERT goes through the row path (which now includes
        // automatic chunk routing). Plain CREATE TIMESERIES keeps
        // the native TimeSeries contract with its metric/value/tags
        // column convention.
        let contract = if query.hypertable.is_some() {
            hypertable_collection_contract(query)
        } else {
            timeseries_collection_contract(query)
        };
        self.inner
            .db
            .snapshot()
            .save_collection_contract(contract)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        save_timeseries_metadata(store.as_ref(), query)?;

        let spec = match &query.hypertable {
            Some(ht) => {
                let mut spec = crate::storage::timeseries::HypertableSpec::new(
                    query.name.clone(),
                    ht.time_column.clone(),
                    ht.chunk_interval_ns,
                )
                .with_complete_chunks();
                if let Some(ttl) = ht.default_ttl_ns {
                    spec = spec.with_ttl_ns(ttl);
                }
                spec
            }
            None => {
                let mut spec = crate::storage::timeseries::HypertableSpec::new(
                    query.name.clone(),
                    "timestamp",
                    DEFAULT_TIMESERIES_CHUNK_INTERVAL_NS,
                )
                .with_complete_chunks();
                if let Some(ttl_ms) = query.retention_ms {
                    spec = spec.with_ttl_ns(ttl_ms.saturating_mul(1_000_000));
                }
                spec
            }
        };
        self.inner.db.snapshot().hypertables().register(spec);

        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|e| RedDBError::Internal(e.to_string()))?;
        // Issue #120 — surface timeseries / hypertable in the
        // schema-vocabulary. The hypertable variant carries the
        // declared time column.
        let columns: Vec<String> = query
            .hypertable
            .as_ref()
            .map(|ht| vec![ht.time_column.clone()])
            .unwrap_or_else(|| vec!["metric".to_string(), "value".to_string()]);
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::CreateCollection {
                collection: query.name.clone(),
                columns,
                type_tags: Vec::new(),
                description: None,
            },
        );

        let noun = if query.hypertable.is_some() {
            "hypertable"
        } else {
            "timeseries"
        };
        let mut msg = format!("{noun} '{}' created", query.name);
        if let Some(ret) = query.retention_ms {
            msg.push_str(&format!(" (retention={}ms)", ret));
        }
        if let Some(cs) = query.chunk_size {
            msg.push_str(&format!(" (chunk_size={})", cs));
        }
        if !query.downsample_policies.is_empty() {
            msg.push_str(&format!(
                " (downsample_policies={})",
                query.downsample_policies.len()
            ));
        }
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &msg,
            "create",
        ))
    }

    pub fn execute_drop_timeseries(
        &self,
        raw_query: &str,
        query: &DropTimeSeriesQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        self.vcs_reject_destructive_ddl(&query.name)?;
        if super::impl_ddl::is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        if store.get_collection(&query.name).is_none() {
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("timeseries '{}' does not exist", query.name),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "timeseries '{}' not found",
                query.name
            )));
        }
        let actual = crate::runtime::ddl::polymorphic_resolver::resolve(
            &query.name,
            &self.inner.db.snapshot(),
        )?;
        if actual != crate::catalog::CollectionModel::TIME_SERIES
            && actual != crate::catalog::CollectionModel::TABLE
        {
            crate::runtime::ddl::polymorphic_resolver::ensure_model_match(
                crate::catalog::CollectionModel::TIME_SERIES,
                actual,
            )?;
        }
        self.publish_collection_drop(&query.name)?;
        self.clear_sealed_timeseries(&query.name)?;
        // Remove from the hypertable registry before dropping the
        // underlying collection — the registry lookup is cheap and
        // staying consistent is the point of having a separate call.
        let _ = self
            .inner
            .db
            .snapshot()
            .hypertables()
            .unregister(&query.name);
        store
            .drop_collection(&query.name)
            .map_err(|e| RedDBError::Internal(e.to_string()))?;
        self.inner
            .db
            .snapshot()
            .clear_collection_default_ttl_ms(&query.name);
        self.inner
            .db
            .snapshot()
            .remove_collection_contract(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        remove_timeseries_records(store.as_ref(), &query.name);
        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|e| RedDBError::Internal(e.to_string()))?;
        // Issue #120 — invalidate the schema-vocabulary entry for the
        // dropped timeseries / hypertable.
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::DropCollection {
                collection: query.name.clone(),
            },
        );
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("timeseries '{}' dropped", query.name),
            "drop",
        ))
    }

    /// Seal every still-open chunk of a hypertable, routing each seal
    /// through [`seal_chunk_with_config`](crate::storage::timeseries::chunk::seal_chunk_with_config)
    /// — the production caller PRD #850 lacked (#911). For a collection
    /// whose contract carries `analytical_storage.columnar = true`, the
    /// chunk's rows are materialised from the entity store into a
    /// `TimeSeriesChunk`, sealed columnar, and the resulting RDCC
    /// `ColumnBlock` recorded in `ChunkMeta.columnar_page` (bytes stashed
    /// for read-back). Columnar-eligible chunks below the projection size
    /// floor stay open and are picked up by a later seal once they grow.
    /// Opted-out chunks fall to the row seal and `columnar_page` stays
    /// `None`. Returns the number of chunks sealed columnar.
    pub fn seal_hypertable_chunks(&self, collection: &str) -> RedDBResult<usize> {
        self.seal_hypertable_chunks_internal(collection, usize::MAX, true)
            .map(|outcome| outcome.columnar_chunks_sealed)
    }

    /// Earlier versions kept a hypertable in the metadata after `DROP TABLE`.
    /// Forget it when the name is free, or when `CREATE TABLE` made a new table
    /// with it: only that statement saves a table definition before the first
    /// `ALTER TABLE`. The rows of the new table stay. In every other case the
    /// hypertable stays too.
    pub(super) fn forget_dropped_hypertables(&self) {
        let db = self.db();
        let hypertables = db.hypertables();
        for name in hypertables.names() {
            let dropped = match db.collection_contract_arc(&name) {
                None => db.store().get_collection(&name).is_none(),
                Some(contract) => {
                    contract.origin == crate::physical::ContractOrigin::Explicit
                        && contract.declared_model == crate::catalog::CollectionModel::TABLE
                        && contract.table_def.is_some()
                        && contract.version == 1
                        && contract.updated_at_unix_ms == contract.created_at_unix_ms
                }
            };
            if dropped {
                hypertables.unregister(&name);
            }
        }
    }

    pub(crate) fn seal_hypertable_chunks_for_checkpoint(
        &self,
        max_chunks: usize,
    ) -> RedDBResult<usize> {
        if max_chunks == 0 {
            return Ok(0);
        }

        let mut remaining = max_chunks;
        let mut sealed = 0usize;
        for collection in self.inner.db.snapshot().hypertables().names() {
            if remaining == 0 {
                break;
            }
            let outcome = self.seal_hypertable_chunks_internal(&collection, remaining, false)?;
            remaining = remaining.saturating_sub(outcome.chunks_sealed);
            sealed += outcome.chunks_sealed;
        }
        Ok(sealed)
    }

    fn seal_hypertable_chunks_internal(
        &self,
        collection: &str,
        max_chunks: usize,
        include_tail_chunk: bool,
    ) -> RedDBResult<SealHypertableChunksOutcome> {
        if max_chunks == 0 || self.vcs_is_versioned(collection)? {
            return Ok(SealHypertableChunksOutcome::default());
        }

        let analytical = self
            .inner
            .db
            .snapshot()
            .collection_contract(collection)
            .and_then(|c| c.analytical_storage.clone());
        let db = self.db();
        let registry = db.hypertables();
        let Some(spec) = registry.get(collection) else {
            return Ok(SealHypertableChunksOutcome::default());
        };
        let time_col = spec.time_column.clone();
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(SealHypertableChunksOutcome::default());
        };

        let chunks = registry.show_chunks(collection);
        let tail_chunk_start = if include_tail_chunk {
            None
        } else {
            chunks.iter().map(|meta| meta.id.start_ns).max()
        };

        let disjoint = chunks
            .windows(2)
            .all(|pair| pair[0].end_ns_exclusive <= pair[1].id.start_ns);

        // A projection can replace a SQL scan only if the entire resident
        // collection is sealed in one stable pass over disjoint windows.
        let mut proof = (analytical.as_ref().is_some_and(|cfg| cfg.columnar)
            && !manager.has_backing()
            && chunks.len() <= max_chunks
            && chunks.iter().all(|meta| {
                !meta.sealed
                    && meta.ttl_override_ns.is_none()
                    && Some(meta.id.start_ns) != tail_chunk_start
            })
            && disjoint)
            .then(|| SqlProjection {
                source: Arc::downgrade(&manager),
                revisions: manager.checkpoint_revisions(),
                backing_revision: None,
                writer_range: None,
                time_column: time_col.clone(),
                rows: 0,
                sum_exact: true,
                value_types: None,
                blocks: Vec::with_capacity(chunks.len()),
                unsealed_windows: Vec::new(),
            });
        let mut sum = ExactSumBound::new();
        let mut outcome = SealHypertableChunksOutcome::default();
        let mut changed = false;
        let mut pages = store.block_pages();
        let columnar_enabled = analytical.as_ref().is_some_and(|cfg| cfg.columnar);
        let mut pending: Vec<_> = chunks
            .into_iter()
            .filter(|meta| !meta.sealed && Some(meta.id.start_ns) != tail_chunk_start)
            .collect();
        while !pending.is_empty() && outcome.chunks_sealed < max_chunks {
            // A row can belong to two windows if they overlap.
            let size = if disjoint {
                pending.len().min(max_chunks - outcome.chunks_sealed)
            } else {
                1
            };
            let later = pending.split_off(size);
            let batch = std::mem::replace(&mut pending, later);
            let (built, reads) = build_time_blocks(
                &manager,
                &time_col,
                &batch,
                TIME_BLOCK_BUFFER_POINTS,
                |row| {
                    if !matches!(
                        row.get_field(&time_col),
                        Some(Value::Integer(_) | Value::BigInt(_))
                    ) || matches!(row.get_field("body"), Some(Value::Json(_)))
                    {
                        proof = None;
                    }
                    if let Some(proof) = &mut proof {
                        let value = row.get_field("value");
                        proof.rows += 1;
                        proof.sum_exact = proof.sum_exact && value.is_some_and(|v| sum.include(v));
                    }
                },
                |meta, points| {
                    if columnar_enabled
                        && points.len() < self.inner.columnar_projection_size_floor_rows
                    {
                        return Ok(None);
                    }
                    let mut chunk = crate::storage::timeseries::TimeSeriesChunk::with_max_points(
                        collection.to_string(),
                        HashMap::new(),
                        points.len().max(1),
                    );
                    for (ts, value) in &points {
                        chunk.append(*ts, *value);
                    }
                    let routed = crate::storage::timeseries::chunk::seal_chunk_with_config(
                        &mut chunk,
                        analytical.as_ref(),
                        meta.id.start_ns,
                        0,
                    )
                    .map_err(|err| {
                        RedDBError::Internal(format!("columnar seal failed: {err:?}"))
                    })?;
                    let clock_proof = if columnar_enabled
                        && ts_clock_count_enabled()
                        && !registry.is_clock_proof_pressure_shed()
                    {
                        chunk
                            .sorted_timestamps()
                            .and_then(ClockScheduleProof::infer_from_sorted)
                    } else {
                        None
                    };
                    Ok(Some((routed, clock_proof)))
                },
            )?;
            if reads > 1 {
                proof = None;
            }
            let mut locations = Vec::new();
            if let Some(pages) = &mut pages {
                let mut blocks = Vec::new();
                for (routed, _) in built.iter().flatten() {
                    if let crate::storage::timeseries::chunk::SealedChunkStorage::Columnar(bytes) =
                        routed
                    {
                        blocks.push(bytes.as_slice());
                    }
                }
                locations = pages.write(&blocks, &[])?;
                // The registry shows them to others from here on.
                pages.offer();
            }
            let mut locations = locations.into_iter();
            for (meta, block) in batch.iter().zip(built) {
                let Some((routed, clock_proof)) = block else {
                    proof = None;
                    continue;
                };
                match routed {
                    crate::storage::timeseries::chunk::SealedChunkStorage::Columnar(bytes) => {
                        // Without a paged file there is no page.
                        let page = locations.next().unwrap_or_else(|| {
                            let length = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                            crate::storage::engine::PageLocation::new(0, 0, length)
                        });
                        let block = Arc::new(SealedColumnBlock::new(bytes, clock_proof));
                        if let Some(proof) = &mut proof {
                            proof.blocks.push(Arc::downgrade(&block));
                        }
                        registry.seal_shared_block(&meta.id, page, block);
                        outcome.columnar_chunks_sealed += 1;
                    }
                    crate::storage::timeseries::chunk::SealedChunkStorage::Row => {
                        registry.seal_chunk(&meta.id);
                    }
                }
                outcome.chunks_sealed += 1;
                changed = true;
            }
        }
        if let Some(mut proof) = proof {
            proof.value_types = Some(sum.types());
            if proof.rows > 0
                && proof.rows == manager.count() as u64
                && proof.revisions == manager.checkpoint_revisions()
            {
                registry.publish_sql_projection(collection, proof);
                hypertable_block_cache::note_projection_rebuild();
            }
        }
        if changed {
            let persist = || {
                let db = self.inner.db.snapshot();
                db.persist_metadata()
                    .map_err(|e| RedDBError::Internal(e.to_string()))
            };
            match pages {
                Some(pages) => pages.publish(persist)?,
                None => persist()?,
            }
        }
        Ok(outcome)
    }

    /// A checkpoint can replace the resident segments with an immutable
    /// backing. At boot the WAL can have changed rows since the block was
    /// written. Neither page locations nor row counts alone prove equivalence.
    pub(super) fn revalidate_sealed_projections(&self, phase: ProjectionRefresh) -> bool {
        #[cfg(test)]
        REVALIDATE_SEALED_PROJECTIONS_CALLS.with(|c| c.set(c.get().saturating_add(1)));
        let mut changed = false;
        let db = self.db();
        let registry = db.hypertables();
        for spec in registry.list() {
            let name = &spec.name;
            let Some(contract) = db.collection_contract_arc(name) else {
                continue;
            };
            if spec.default_ttl_ns.is_some()
                || !contract.append_only
                || !contract
                    .analytical_storage
                    .as_ref()
                    .is_some_and(|cfg| cfg.columnar)
            {
                continue;
            }
            let Some(manager) = db.store().get_collection(name) else {
                continue;
            };
            let backing = manager.has_backing().then(|| manager.backing_revision());
            if registry.sql_projection(name).is_some_and(|p| {
                p.source.ptr_eq(&Arc::downgrade(&manager))
                    && p.backing_revision == backing
                    && p.revisions == manager.checkpoint_revisions()
            }) {
                hypertable_block_cache::note_projection_hit();
                continue;
            }
            let chunks = registry.show_chunks(name);
            let has_sealed_columnar = chunks.iter().any(|c| c.sealed && c.columnar_page.is_some());
            if chunks.is_empty()
                || !has_sealed_columnar
                || chunks.iter().any(|c| c.ttl_override_ns.is_some())
                || !chunks
                    .windows(2)
                    .all(|pair| pair[0].end_ns_exclusive <= pair[1].id.start_ns)
                || self.vcs_is_versioned(name).unwrap_or(true)
            {
                continue;
            }
            if let Some((proof, seal)) =
                verified_projection(self, registry, &spec, &chunks, &manager, &contract, phase)
            {
                if let Some(seal) = seal {
                    registry.remember_projection_seal(name, seal);
                    changed = true;
                }
                registry.publish_sql_projection(name, proof);
            }
        }
        changed
    }

    /// The seal of an older version has no value types, so a SUM over whole
    /// numbers reads the rows. The first one asks for this: read them once in
    /// the background, with no lock held, and save the types with the seal.
    pub(super) fn find_wanted_value_types(&self, stopped: &std::sync::atomic::AtomicBool) {
        let db = self.db();
        let registry = db.hypertables();
        let mut found = false;
        for name in registry.take_wanted_value_types() {
            let Some(projection) = registry.sql_projection(&name) else {
                continue;
            };
            if projection.value_types.is_some() {
                continue;
            }
            if let Some(types) = self.sealed_value_types(&name, &projection, stopped) {
                if registry.remember_value_types(&name, &projection, types) {
                    found = true;
                    self.invalidate_result_cache_for_table(&name);
                }
            }
        }
        // A server that may not write finds them again after a restart.
        if found
            && self
                .check_write(super::write_gate::WriteKind::Maintenance)
                .is_ok()
        {
            if let Err(error) = db.persist_metadata() {
                tracing::warn!(%error, "saving the value types of a hypertable failed");
            }
        }
    }

    /// The value types of exactly the rows that `projection` describes. They
    /// are read from its immutable base, so a change of the table meanwhile
    /// can't make the answer wrong: it needs another projection anyway.
    fn sealed_value_types(
        &self,
        name: &str,
        projection: &SqlProjection,
        stopped: &std::sync::atomic::AtomicBool,
    ) -> Option<SealedValueTypes> {
        let store = self.db().store();
        let manager = store.get_collection(name)?;
        let rows = {
            let _publication = store.vault_publication_lock.lock();
            if !projection.source.ptr_eq(&Arc::downgrade(&manager))
                || projection.backing_revision != Some(manager.backing_revision())
                || manager.clean_backing_cut().is_none()
            {
                return None;
            }
            manager.try_paged_physical_cursor().ok()??
        };
        let mut sum = ExactSumBound::new();
        let mut read = 0u64;
        for row in rows {
            if read.is_multiple_of(1024) && stopped.load(std::sync::atomic::Ordering::Acquire) {
                return None;
            }
            let (entity, _) = row.ok()?;
            sum.include_type(entity.data.as_row()?.get_field("value")?);
            read += 1;
        }
        (read == projection.rows).then(|| sum.types())
    }

    /// Read-only snapshot of hypertable zone-map block pruning and projection
    /// cache counters for Prometheus `/metrics` exposition (`B-113`):
    /// `(zone_blocks_total, zone_blocks_candidate_total, projection_hits, projection_rebuilds)`.
    pub(crate) fn hypertable_metrics_counters(&self) -> (u64, u64, u64, u64) {
        let snap = hypertable_block_cache::telemetry_snapshot();
        (
            snap.zone_blocks_total(),
            snap.zone_blocks_candidate_total(),
            snap.projection_hits,
            snap.projection_rebuilds,
        )
    }

    /// Count this hypertable's chunks that were sealed columnar — i.e.
    /// whose `ChunkMeta.columnar_page` is set (#911). Lets a caller assert
    /// the columnar arm fired without exposing the registry's chunk type.
    pub fn columnar_chunk_count(&self, collection: &str) -> usize {
        self.inner
            .db
            .snapshot()
            .hypertables()
            .show_chunks(collection)
            .iter()
            .filter(|meta| meta.columnar_page.is_some())
            .count()
    }

    /// Read back a columnar-sealed chunk's points over `[start_ns, end_ns]`
    /// (inclusive) via the #856 column-block range scan, decoding the RDCC
    /// `ColumnBlock` recorded by [`seal_hypertable_chunks`](Self::seal_hypertable_chunks).
    /// `None` when the chunk was not sealed columnar (or its bytes are not
    /// RAM-resident). Points come back as `(timestamp_ns, value)`.
    pub fn columnar_chunk_points(
        &self,
        collection: &str,
        chunk_start_ns: u64,
        start_ns: u64,
        end_ns: u64,
    ) -> Option<Vec<(u64, f64)>> {
        if self.vcs_is_versioned(collection).ok()? {
            return None;
        }
        let id = crate::storage::timeseries::ChunkId {
            hypertable: collection.to_string(),
            start_ns: chunk_start_ns,
        };
        let bytes = self.inner.db.snapshot().hypertables().columnar_block(&id)?;
        let scan =
            crate::storage::timeseries::chunk::query_column_block_range(&bytes, start_ns, end_ns)
                .ok()?;
        Some(
            scan.points
                .iter()
                .map(|p| (p.timestamp_ns, p.value))
                .collect(),
        )
    }

    pub fn columnar_chunk_range_scan(
        &self,
        collection: &str,
        chunk_start_ns: u64,
        start_ns: u64,
        end_ns: u64,
    ) -> Option<crate::storage::timeseries::chunk::PrunedColumnScan> {
        if self.vcs_is_versioned(collection).ok()? {
            return None;
        }
        let id = crate::storage::timeseries::ChunkId {
            hypertable: collection.to_string(),
            start_ns: chunk_start_ns,
        };
        let bytes = self.inner.db.snapshot().hypertables().columnar_block(&id)?;
        crate::storage::timeseries::chunk::query_column_block_range(&bytes, start_ns, end_ns).ok()
    }

    pub fn columnar_chunk_value_eq_scan(
        &self,
        collection: &str,
        chunk_start_ns: u64,
        target: f64,
    ) -> Option<crate::storage::timeseries::chunk::PrunedColumnScan> {
        if self.vcs_is_versioned(collection).ok()? {
            return None;
        }
        let id = crate::storage::timeseries::ChunkId {
            hypertable: collection.to_string(),
            start_ns: chunk_start_ns,
        };
        let bytes = self.inner.db.snapshot().hypertables().columnar_block(&id)?;
        crate::storage::timeseries::chunk::query_column_block_value_eq(&bytes, target).ok()
    }

    /// Read-bridge (#861): read every point of `collection` in the
    /// inclusive range `[start_ns, end_ns]`, dispatching **per chunk** on
    /// its storage format so row-stored and columnar (`RDCC`) chunks
    /// coexist after `COLUMNAR` is enabled — with no mass rewrite of the
    /// pre-existing row data.
    ///
    /// Each chunk's [`ChunkMeta::format`](crate::storage::timeseries::ChunkMeta::format)
    /// is the format-version gate:
    /// - [`ChunkFormat::ColumnarV1`] → decode the chunk's RDCC `ColumnBlock`
    ///   through the granule-pruned column-block range scan, after
    ///   confirming the block's embedded `format_version` is one this build
    ///   understands ([`peek_column_block_version`]).
    /// - [`ChunkFormat::Row`] → materialise the chunk's rows from the
    ///   entity/row store, the same reader the seal sources from.
    ///
    /// Points come back merged and timestamp-ordered, so a caller sees one
    /// logical series regardless of how each chunk is physically stored.
    /// Chunk windows are disjoint, so a columnar chunk is read only through
    /// its RDCC block and never double-counted via the row path.
    pub fn read_bridge_points(
        &self,
        collection: &str,
        start_ns: u64,
        end_ns: u64,
    ) -> RedDBResult<Vec<(u64, f64)>> {
        use crate::storage::timeseries::ChunkFormat;
        use crate::storage::unified::column_block::{
            peek_column_block_version, COLUMN_BLOCK_VERSION_V1,
        };

        let db = self.db();
        let registry = db.hypertables();
        let spec = registry.get(collection);

        // Shared column blocks have no branch lineage or MVCC stamps. Read
        // canonical versions instead, including chunks sealed before opt-in.
        if self.vcs_is_versioned(collection)? {
            let mut points: Vec<_> = self
                .scan_collection(collection, None, usize::MAX)?
                .items
                .into_iter()
                .filter_map(|entity| match entity.data {
                    EntityData::TimeSeries(point) => Some((point.timestamp_ns, point.value)),
                    EntityData::Row(row) => Some((
                        row.get_field(&spec.as_ref()?.time_column)
                            .and_then(field_as_u64)?,
                        row.get_field("value").and_then(field_as_f64).unwrap_or(0.0),
                    )),
                    _ => None,
                })
                .filter(|(timestamp, _)| *timestamp >= start_ns && *timestamp <= end_ns)
                .collect();
            points.sort_by_key(|(timestamp, _)| *timestamp);
            return Ok(points);
        }

        let Some(spec) = spec else {
            return Ok(Vec::new());
        };
        let time_col = spec.time_column.clone();
        let store = self.inner.db.snapshot().store();
        let mut out: Vec<(u64, f64)> = Vec::new();
        for meta in registry.show_chunks(collection) {
            // Skip chunks whose observed window cannot intersect the query.
            // An empty chunk has min_ts_ns == u64::MAX, so it is skipped.
            if meta.max_ts_ns < start_ns || meta.min_ts_ns > end_ns {
                continue;
            }
            match meta.format() {
                ChunkFormat::ColumnarV1 => {
                    // RDCC reader. Bytes may be absent post-restart (pending
                    // the durable page-write bridge); nothing to read then.
                    let Some(bytes) = registry.columnar_block(&meta.id) else {
                        continue;
                    };
                    // Format-version gate: reject a block this build cannot
                    // read rather than mis-decode it.
                    match peek_column_block_version(&bytes) {
                        Some(COLUMN_BLOCK_VERSION_V1) => {}
                        Some(v) => {
                            return Err(RedDBError::Internal(format!(
                                "chunk {} @ {} carries unsupported columnar format version {v}",
                                meta.id.hypertable, meta.id.start_ns
                            )));
                        }
                        None => {
                            return Err(RedDBError::Internal(format!(
                                "chunk {} @ {} is flagged columnar but its block is not RDCC",
                                meta.id.hypertable, meta.id.start_ns
                            )));
                        }
                    }
                    let scan = crate::storage::timeseries::chunk::query_column_block_range(
                        &bytes, start_ns, end_ns,
                    )
                    .map_err(|err| {
                        RedDBError::Internal(format!("columnar read-bridge decode failed: {err:?}"))
                    })?;
                    out.extend(scan.points.iter().map(|p| (p.timestamp_ns, p.value)));
                }
                ChunkFormat::Row => {
                    // Row reader: materialise the chunk window, then filter
                    // to the inclusive query range (mirrors the columnar
                    // scan's `[start_ns, end_ns]` contract).
                    let Some(manager) = store.get_collection(collection) else {
                        continue;
                    };
                    let chunk_start = meta.id.start_ns;
                    let chunk_end = meta.end_ns_exclusive;
                    out.extend(
                        materialize_row_points(&manager, &time_col, chunk_start, chunk_end)?
                            .into_iter()
                            .filter(|(ts, _)| *ts >= start_ns && *ts <= end_ns),
                    );
                }
            }
        }
        out.sort_by_key(|(ts, _)| *ts);
        Ok(out)
    }
}

// query_all only sees resident segments. A checkpoint can move a series
// dictionary or a tag posting to the paged base while newer rows stay resident.
fn series_catalog_rows(
    manager: &crate::storage::SegmentManager,
    matches: impl Fn(&UnifiedEntity) -> bool,
) -> RedDBResult<Vec<UnifiedEntity>> {
    let mut rows = Vec::new();
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if matches(entity) {
                rows.push(entity.clone());
            }
            true
        })
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    Ok(rows)
}

/// Per-batch cache for [`intern_timeseries_series`] used inside
/// `LogicalChangeApplier::apply_batch` while `store.vault_publication_lock` is
/// already held for the entire batch.
///
/// Turns O(N * S) full scans of `red.timeseries.series` + O(S * K * T) full
/// scans of `red.timeseries.tag_index` + O(S) full scans of `red.config` into
/// O(1) hash lookups after a single lazy scan per collection.
#[derive(Default)]
pub(crate) struct TimeseriesBatchInterner {
    collections: HashMap<String, CollectionSeriesCache>,
    tag_index: Option<HashMap<(String, String, String), UnifiedEntity>>,
}

struct CollectionSeriesCache {
    by_metric: HashMap<String, HashMap<String, u64>>,
    next_id: u64,
    count: usize,
    ceiling: Option<usize>,
}

impl TimeseriesBatchInterner {
    pub(crate) fn intern(
        &mut self,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        metric: &str,
        tags: &HashMap<String, String>,
    ) -> RedDBResult<u64> {
        let canonical_tags = canonical_timeseries_tags(tags);
        let _publication = store.vault_publication_lock.lock();
        if !self.collections.contains_key(collection) {
            let _ = store.get_or_create_collection(TIMESERIES_SERIES_COLLECTION);
            let manager = store
                .get_collection(TIMESERIES_SERIES_COLLECTION)
                .ok_or_else(|| {
                    RedDBError::Internal("timeseries series dictionary missing".to_string())
                })?;
            let mut by_metric: HashMap<String, HashMap<String, u64>> = HashMap::new();
            let mut next_id = 0u64;
            let mut count = 0usize;
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if let Some(row) = entity.data.as_row() {
                        if row_text(row, "collection") == Some(collection) {
                            count += 1;
                            if let Some(existing_id) = row_u64(row, "series_id") {
                                next_id = next_id.max(existing_id.saturating_add(1));
                                if let (Some(m), Some(ct)) =
                                    (row_text(row, "metric"), row_text(row, "canonical_tags"))
                                {
                                    by_metric
                                        .entry(m.to_string())
                                        .or_default()
                                        .entry(ct.to_string())
                                        .or_insert(existing_id);
                                }
                            }
                        }
                    }
                    true
                })
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.collections.insert(
                collection.to_string(),
                CollectionSeriesCache {
                    by_metric,
                    next_id,
                    count,
                    ceiling: None,
                },
            );
        }

        let cache = self
            .collections
            .get_mut(collection)
            .expect("inserted collection series cache");
        if let Some(&existing_id) = cache
            .by_metric
            .get(metric)
            .and_then(|by_tags| by_tags.get(&canonical_tags))
        {
            return Ok(existing_id);
        }

        let ceiling = *cache
            .ceiling
            .get_or_insert_with(|| timeseries_max_series_per_collection(store, collection));
        if cache.count >= ceiling {
            return Err(RedDBError::Query(format!(
                "timeseries collection '{collection}' has reached its distinct series ceiling of {ceiling}"
            )));
        }

        let series_id = cache.next_id;
        let mut fields = HashMap::new();
        fields.insert(
            "collection".to_string(),
            Value::text(collection.to_string()),
        );
        fields.insert("series_id".to_string(), Value::UnsignedInteger(series_id));
        fields.insert("metric".to_string(), Value::text(metric.to_string()));
        fields.insert(
            "canonical_tags".to_string(),
            Value::text(canonical_tags.clone()),
        );
        fields.insert("tags".to_string(), encoded_timeseries_tags_value(tags));

        store
            .insert_auto(
                TIMESERIES_SERIES_COLLECTION,
                UnifiedEntity::new(
                    EntityId::new(0),
                    EntityKind::TableRow {
                        table: Arc::from(TIMESERIES_SERIES_COLLECTION),
                        row_id: 0,
                    },
                    EntityData::Row(crate::storage::RowData {
                        columns: Vec::new(),
                        named: Some(Box::new(fields)),
                        schema: None,
                    }),
                ),
            )
            .map_err(|err| RedDBError::Internal(err.to_string()))?;

        cache.next_id = series_id.saturating_add(1);
        cache.count += 1;
        cache
            .by_metric
            .entry(metric.to_string())
            .or_default()
            .insert(canonical_tags, series_id);

        if !tags.is_empty() {
            self.maintain_tag_index(store, collection, series_id, tags)?;
        }

        Ok(series_id)
    }

    fn maintain_tag_index(
        &mut self,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        series_id: u64,
        tags: &HashMap<String, String>,
    ) -> RedDBResult<()> {
        let _ = store.get_or_create_collection(TIMESERIES_TAG_INDEX_COLLECTION);
        let manager = store
            .get_collection(TIMESERIES_TAG_INDEX_COLLECTION)
            .ok_or_else(|| RedDBError::Internal("timeseries tag index missing".to_string()))?;

        if self.tag_index.is_none() {
            let mut loaded = HashMap::new();
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if let Some(row) = entity.data.as_row() {
                        if let (Some(c), Some(k), Some(v)) = (
                            row_text(row, "collection"),
                            row_text(row, "tag_key"),
                            row_text(row, "tag_value"),
                        ) {
                            loaded
                                .entry((c.to_string(), k.to_string(), v.to_string()))
                                .or_insert_with(|| entity.clone());
                        }
                    }
                    true
                })
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.tag_index = Some(loaded);
        }
        let tag_index = self.tag_index.as_mut().expect("loaded tag index");

        for (tag_key, tag_value) in tags {
            let key = (collection.to_string(), tag_key.clone(), tag_value.clone());
            if let Some(entity) = tag_index.get_mut(&key) {
                let EntityData::Row(row) = &mut entity.data else {
                    continue;
                };
                let mut ids = row
                    .get_field("series_ids")
                    .map(series_ids_from_value)
                    .unwrap_or_default();
                if !ids.contains(&series_id) {
                    ids.push(series_id);
                    ids.sort_unstable();
                    set_row_field(row, "series_ids", series_ids_value(&ids));
                    manager
                        .update(entity.clone())
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    store
                        .persist_entity_refs_to_pager_wal_only(
                            TIMESERIES_TAG_INDEX_COLLECTION,
                            &[entity],
                        )
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                }
                continue;
            }

            let mut fields = HashMap::new();
            fields.insert(
                "collection".to_string(),
                Value::text(collection.to_string()),
            );
            fields.insert("tag_key".to_string(), Value::text(tag_key.clone()));
            fields.insert("tag_value".to_string(), Value::text(tag_value.clone()));
            fields.insert("series_ids".to_string(), series_ids_value(&[series_id]));

            let mut entity = UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: Arc::from(TIMESERIES_TAG_INDEX_COLLECTION),
                    row_id: 0,
                },
                EntityData::Row(crate::storage::RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(fields)),
                    schema: None,
                }),
            );
            let inserted_id = store
                .insert_auto(TIMESERIES_TAG_INDEX_COLLECTION, entity.clone())
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            entity.id = inserted_id;
            tag_index.insert(key, entity);
        }

        Ok(())
    }
}

/// Live in-memory `red.timeseries.series` dictionary cache stored on
/// [`crate::storage::unified::UnifiedStore`] (B-23).
///
/// Self-validated by `stamp` (`ConfigStamp` of `red.timeseries.series`) so any
/// external mutation, drop, delete, rollback, checkpoint, or WAL replay
/// automatically invalidates it. Existing-series lookups hit the read lock in
/// O(1) without touching `vault_publication_lock` or scanning the collection.
pub(crate) struct TimeseriesSeriesCache {
    generation: Arc<()>,
    stamp: crate::storage::unified::store::ConfigStamp,
    collections: HashMap<String, CachedSeriesCollection>,
}

#[derive(Default)]
struct CachedSeriesCollection {
    by_metric: HashMap<String, HashMap<String, u64>>,
    next_id: u64,
    count: usize,
}

fn rebuild_timeseries_series_cache(
    manager: &std::sync::Arc<crate::storage::unified::SegmentManager>,
    stamp: crate::storage::unified::store::ConfigStamp,
) -> RedDBResult<TimeseriesSeriesCache> {
    let mut collections: HashMap<String, CachedSeriesCollection> = HashMap::new();
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if let Some(row) = entity.data.as_row() {
                if let Some(col) = row_text(row, "collection") {
                    let entry = collections.entry(col.to_string()).or_default();
                    entry.count += 1;
                    if let Some(existing_id) = row_u64(row, "series_id") {
                        entry.next_id = entry.next_id.max(existing_id.saturating_add(1));
                        if let (Some(m), Some(ct)) =
                            (row_text(row, "metric"), row_text(row, "canonical_tags"))
                        {
                            entry
                                .by_metric
                                .entry(m.to_string())
                                .or_default()
                                .entry(ct.to_string())
                                .or_insert(existing_id);
                        }
                    }
                }
            }
            true
        })
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    Ok(TimeseriesSeriesCache {
        generation: Arc::new(()),
        stamp,
        collections,
    })
}

#[cfg(test)]
thread_local! {
    static INSERT_SERIES_HITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Default)]
pub(super) struct TimeseriesInsertBatch {
    by_input: HashMap<Vec<u8>, PreparedTimeseriesTags>,
}

pub(super) struct PreparedTimeseriesTags {
    pub(super) tags: HashMap<String, String>,
    pub(super) key: TimeseriesInsertKey,
}

pub(super) struct TimeseriesInsertKey {
    canonical: String,
    series: Option<ResolvedSeries>,
}

struct ResolvedSeries {
    generation: Arc<()>,
    collection: String,
    metric: String,
    id: u64,
}

impl TimeseriesInsertBatch {
    const KEY_BYTES_MAX: usize = 1024;

    pub(super) fn prepare(
        &mut self,
        fields: Vec<(String, Value)>,
    ) -> RedDBResult<Option<&mut PreparedTimeseriesTags>> {
        use std::collections::hash_map::Entry;
        const TAG_SETS_MAX: usize = 64;

        let input = fields
            .into_iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("tags"));
        let bytes = match input.map(|(_, value)| value) {
            Some(Value::Json(bytes)) if bytes.len() <= Self::KEY_BYTES_MAX => bytes,
            Some(Value::Text(text)) if text.len() <= Self::KEY_BYTES_MAX => {
                text.as_bytes().to_vec()
            }
            None | Some(Value::Null) => b"{}".to_vec(),
            _ => return Ok(None),
        };
        let full = self.by_input.len() >= TAG_SETS_MAX;
        match self.by_input.entry(bytes) {
            Entry::Occupied(entry) => Ok(Some(entry.into_mut())),
            Entry::Vacant(_) if full => Ok(None),
            Entry::Vacant(entry) => {
                let tags = super::impl_dml_support::parse_timeseries_tags_json(entry.key())?;
                let key = TimeseriesInsertKey {
                    canonical: canonical_timeseries_tags(&tags),
                    series: None,
                };
                Ok(Some(entry.insert(PreparedTimeseriesTags { tags, key })))
            }
        }
    }
}

impl TimeseriesSeriesCache {
    fn remember_series(
        &self,
        key: Option<&mut TimeseriesInsertKey>,
        collection: &str,
        metric: &str,
        id: u64,
    ) {
        if let Some(key) = key {
            if metric.len().max(collection.len()) > TimeseriesInsertBatch::KEY_BYTES_MAX {
                return;
            }
            key.series = Some(ResolvedSeries {
                generation: Arc::clone(&self.generation),
                collection: collection.to_owned(),
                metric: metric.to_owned(),
                id,
            });
        }
    }
}

pub(crate) fn intern_timeseries_series(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    metric: &str,
    tags: &HashMap<String, String>,
) -> RedDBResult<u64> {
    intern_timeseries_insert(store, collection, metric, tags, None)
}

pub(super) fn intern_timeseries_insert(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    metric: &str,
    tags: &HashMap<String, String>,
    key: Option<&mut TimeseriesInsertKey>,
) -> RedDBResult<u64> {
    let encoded;
    let canonical_tags = if let Some(key) = &key {
        key.canonical.as_str()
    } else {
        encoded = canonical_timeseries_tags(tags);
        &encoded
    };

    // Fast path (B-23): existing series lookup under read lock only — zero
    // `vault_publication_lock` contention and zero `red.timeseries.series` scans.
    if let Some(manager) = store.get_collection(TIMESERIES_SERIES_COLLECTION) {
        let stamp = crate::storage::unified::UnifiedStore::collection_stamp(&manager);
        if let Some(cache) = store.timeseries_series_cache.read().as_ref() {
            if cache.stamp == stamp {
                if let Some(series) = key.as_ref().and_then(|key| key.series.as_ref()) {
                    if Arc::ptr_eq(&series.generation, &cache.generation)
                        && series.collection == collection
                        && series.metric == metric
                    {
                        #[cfg(test)]
                        INSERT_SERIES_HITS.with(|hits| hits.set(hits.get() + 1));
                        return Ok(series.id);
                    }
                }
                if let Some(&existing_id) = cache
                    .collections
                    .get(collection)
                    .and_then(|c| c.by_metric.get(metric))
                    .and_then(|by_tags| by_tags.get(canonical_tags))
                {
                    cache.remember_series(key, collection, metric, existing_id);
                    return Ok(existing_id);
                }
            }
        }
    }

    let _ = store.get_or_create_collection(TIMESERIES_SERIES_COLLECTION);
    let manager = store
        .get_collection(TIMESERIES_SERIES_COLLECTION)
        .ok_or_else(|| RedDBError::Internal("timeseries series dictionary missing".to_string()))?;

    // Replay already holds this reentrant lock. A separate dictionary lock
    // would invert the order when a local insert publishes the new series.
    let _publication = store.vault_publication_lock.lock();
    let stamp = crate::storage::unified::UnifiedStore::collection_stamp(&manager);

    // Ensure the cache matches the current `red.timeseries.series` stamp.
    let (next_id, current_count) = {
        let mut cache_guard = store.timeseries_series_cache.write();
        let needs_rebuild = cache_guard
            .as_ref()
            .is_none_or(|cache| cache.stamp != stamp);
        if needs_rebuild {
            *cache_guard = Some(rebuild_timeseries_series_cache(&manager, stamp)?);
        }
        let cache = cache_guard.as_ref().expect("populated series cache");
        if let Some(col_cache) = cache.collections.get(collection) {
            if let Some(&existing_id) = col_cache
                .by_metric
                .get(metric)
                .and_then(|by_tags| by_tags.get(canonical_tags))
            {
                cache.remember_series(key, collection, metric, existing_id);
                return Ok(existing_id);
            }
            (col_cache.next_id, col_cache.count)
        } else {
            (0, 0)
        }
    };

    let ceiling = timeseries_max_series_per_collection(store, collection);
    if current_count >= ceiling {
        return Err(RedDBError::Query(format!(
            "timeseries collection '{collection}' has reached its distinct series ceiling of {ceiling}"
        )));
    }

    let series_id = next_id;
    let mut fields = HashMap::new();
    fields.insert(
        "collection".to_string(),
        Value::text(collection.to_string()),
    );
    fields.insert("series_id".to_string(), Value::UnsignedInteger(series_id));
    fields.insert("metric".to_string(), Value::text(metric.to_string()));
    fields.insert("canonical_tags".to_string(), Value::text(canonical_tags));
    fields.insert(
        "tags".to_string(),
        Value::Json(canonical_tags.as_bytes().to_vec()),
    );

    store
        .insert_auto(
            TIMESERIES_SERIES_COLLECTION,
            UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: Arc::from(TIMESERIES_SERIES_COLLECTION),
                    row_id: 0,
                },
                EntityData::Row(crate::storage::RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(fields)),
                    schema: None,
                }),
            ),
        )
        .map_err(|err| RedDBError::Internal(err.to_string()))?;

    maintain_timeseries_tag_index(store, collection, series_id, tags)?;

    // Update cache in-place and advance its stamp to match the post-insert
    // state so the very next point hits the O(1) read-lock fast path.
    let post_stamp = crate::storage::unified::UnifiedStore::collection_stamp(&manager);
    let mut cache_guard = store.timeseries_series_cache.write();
    if let Some(cache) = cache_guard.as_mut() {
        let entry = cache.collections.entry(collection.to_string()).or_default();
        entry.next_id = entry.next_id.max(series_id.saturating_add(1));
        entry.count += 1;
        entry
            .by_metric
            .entry(metric.to_string())
            .or_default()
            .insert(canonical_tags.to_owned(), series_id);
        cache.stamp = post_stamp;
        cache.remember_series(key, collection, metric, series_id);
    }

    Ok(series_id)
}

pub(crate) fn timeseries_tag_index_series_candidates(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    filter: &Filter,
) -> Option<HashSet<u64>> {
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let tag_key = timeseries_tag_field(field)?;
            let tag_values = value_to_tag_index_texts(value)?;
            lookup_timeseries_tag_index(store, collection, tag_key, &tag_values)
        }
        Filter::In { field, values } => {
            let tag_key = timeseries_tag_field(field)?;
            let tag_values = values
                .iter()
                .map(value_to_tag_index_texts)
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            lookup_timeseries_tag_index(store, collection, tag_key, &tag_values)
        }
        Filter::And(left, right) => {
            match (
                timeseries_tag_index_series_candidates(store, collection, left),
                timeseries_tag_index_series_candidates(store, collection, right),
            ) {
                (Some(left), Some(right)) => {
                    Some(left.intersection(&right).copied().collect::<HashSet<_>>())
                }
                (Some(candidates), None) | (None, Some(candidates)) => Some(candidates),
                (None, None) => None,
            }
        }
        Filter::Or(left, right) => {
            let mut left = timeseries_tag_index_series_candidates(store, collection, left)?;
            let right = timeseries_tag_index_series_candidates(store, collection, right)?;
            left.extend(right);
            Some(left)
        }
        _ => None,
    }
}

pub(crate) fn strip_indexed_timeseries_tag_filter(filter: &Filter) -> Option<Filter> {
    match filter {
        Filter::Compare { field, op, value }
            if *op == CompareOp::Eq
                && timeseries_tag_field(field).is_some()
                && value_to_tag_index_texts(value).is_some() =>
        {
            None
        }
        Filter::In { field, values }
            if timeseries_tag_field(field).is_some()
                && values
                    .iter()
                    .all(|value| value_to_tag_index_texts(value).is_some()) =>
        {
            None
        }
        Filter::And(left, right) => match (
            strip_indexed_timeseries_tag_filter(left),
            strip_indexed_timeseries_tag_filter(right),
        ) {
            (Some(left), Some(right)) => Some(Filter::And(Box::new(left), Box::new(right))),
            (Some(filter), None) | (None, Some(filter)) => Some(filter),
            (None, None) => None,
        },
        _ => Some(filter.clone()),
    }
}

fn maintain_timeseries_tag_index(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    series_id: u64,
    tags: &HashMap<String, String>,
) -> RedDBResult<()> {
    let _ = store.get_or_create_collection(TIMESERIES_TAG_INDEX_COLLECTION);
    let manager = store
        .get_collection(TIMESERIES_TAG_INDEX_COLLECTION)
        .ok_or_else(|| RedDBError::Internal("timeseries tag index missing".to_string()))?;

    for (tag_key, tag_value) in tags {
        let existing = series_catalog_rows(&manager, |entity| {
            tag_index_row_matches(entity, collection, tag_key, tag_value)
        })?
        .into_iter()
        .next();

        if let Some(mut entity) = existing {
            let EntityData::Row(row) = &mut entity.data else {
                continue;
            };
            let mut ids = row
                .get_field("series_ids")
                .map(series_ids_from_value)
                .unwrap_or_default();
            if !ids.contains(&series_id) {
                ids.push(series_id);
                ids.sort_unstable();
                set_row_field(row, "series_ids", series_ids_value(&ids));
                manager
                    .update(entity.clone())
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                // The segment update alone disappears on crash. Capture the
                // expanded posting list in the same WAL as the new series.
                store
                    .persist_entity_refs_to_pager_wal_only(
                        TIMESERIES_TAG_INDEX_COLLECTION,
                        &[&entity],
                    )
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
            continue;
        }

        let mut fields = HashMap::new();
        fields.insert(
            "collection".to_string(),
            Value::text(collection.to_string()),
        );
        fields.insert("tag_key".to_string(), Value::text(tag_key.clone()));
        fields.insert("tag_value".to_string(), Value::text(tag_value.clone()));
        fields.insert("series_ids".to_string(), series_ids_value(&[series_id]));

        store
            .insert_auto(
                TIMESERIES_TAG_INDEX_COLLECTION,
                UnifiedEntity::new(
                    EntityId::new(0),
                    EntityKind::TableRow {
                        table: Arc::from(TIMESERIES_TAG_INDEX_COLLECTION),
                        row_id: 0,
                    },
                    EntityData::Row(crate::storage::RowData {
                        columns: Vec::new(),
                        named: Some(Box::new(fields)),
                        schema: None,
                    }),
                ),
            )
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
    }

    Ok(())
}

pub(crate) struct TimeseriesTagCache {
    owner: std::sync::Weak<crate::storage::SegmentManager>,
    revisions: SeriesRevision,
    collection: String,
    index: Option<Arc<SeriesTags>>,
}

#[derive(Clone, PartialEq)]
struct SeriesRevision {
    segments: Vec<(u64, u64)>,
    backing: u64,
    removed: usize,
    rows: usize,
    read_limit: Option<usize>,
}

impl SeriesRevision {
    fn of(manager: &crate::storage::SegmentManager) -> Self {
        Self {
            segments: manager.checkpoint_revisions(),
            backing: manager.backing_revision(),
            removed: manager.backing_removed_count(),
            rows: manager.count(),
            read_limit: manager.backing_read_bytes_max(),
        }
    }
}

#[derive(Default)]
struct SeriesTags {
    by_id: HashMap<u64, HashMap<String, String>>,
    by_key: HashMap<String, HashMap<String, Vec<u64>>>,
}

fn cached_series_tags(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) -> Option<Arc<SeriesTags>> {
    const MAX_SERIES: usize = 8192;
    const MAX_LABELS: usize = 16384;
    const MAX_BYTES: usize = 1024 * 1024;

    let manager = store.get_collection(TIMESERIES_SERIES_COLLECTION)?;
    if manager.count() > MAX_SERIES || collection.len() > 1024 {
        return None;
    }
    let revisions = SeriesRevision::of(&manager);
    if revisions.segments.len() > 1024 {
        return None;
    }
    if let Some(cached) = store.timeseries_tag_cache.read().as_ref() {
        if cached.owner.as_ptr() == Arc::as_ptr(&manager)
            && cached.revisions == revisions
            && cached.collection == collection
        {
            return cached.index.clone();
        }
    }

    let mut index = SeriesTags::default();
    let mut labels = 0;
    let mut bytes = 0;
    let mut complete = true;
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity
                .data
                .as_row()
                .filter(|row| row_text(row, "collection") == Some(collection))
            else {
                return true;
            };
            let (Some(id), Some(raw @ Value::Json(encoded))) =
                (row_u64(row, "series_id"), row.get_field("tags"))
            else {
                complete = false;
                return false;
            };
            if index.by_id.len() >= MAX_SERIES
                || encoded.len() > MAX_BYTES - bytes
                || index.by_id.contains_key(&id)
            {
                complete = false;
                return false;
            }
            bytes += encoded.len();
            let Some(tags) = encoded_tags_from_value(raw) else {
                complete = false;
                return false;
            };
            labels += tags.len();
            if labels > MAX_LABELS {
                complete = false;
                return false;
            }
            for (key, value) in &tags {
                index
                    .by_key
                    .entry(key.clone())
                    .or_default()
                    .entry(value.clone())
                    .or_default()
                    .push(id);
            }
            index.by_id.insert(id, tags);
            true
        })
        .ok()?;
    if revisions != SeriesRevision::of(&manager)
        || !Arc::ptr_eq(
            &manager,
            &store.get_collection(TIMESERIES_SERIES_COLLECTION)?,
        )
    {
        return None;
    }
    let index = complete.then(|| Arc::new(index));
    *store.timeseries_tag_cache.write() = Some(TimeseriesTagCache {
        owner: Arc::downgrade(&manager),
        collection: collection.to_owned(),
        revisions,
        index: index.clone(),
    });
    index
}

fn lookup_timeseries_tag_index(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    tag_key: &str,
    tag_values: &[String],
) -> Option<HashSet<u64>> {
    // Legacy postings may contain only the first series for a shared tag.
    // There is no completeness marker. Derive candidates once per predicate
    // from the dictionary, including its paged base, without rewriting it.
    let wanted = tag_values
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    if let Some(index) = cached_series_tags(store, collection) {
        let mut ids = HashSet::new();
        if let Some(values) = index.by_key.get(tag_key) {
            for value in wanted {
                if let Some(matching) = values.get(value) {
                    ids.extend(matching.iter().copied());
                }
            }
        }
        return Some(ids);
    }
    let manager = store.get_collection(TIMESERIES_SERIES_COLLECTION)?;
    let mut ids = HashSet::new();
    let mut complete = true;
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity
                .data
                .as_row()
                .filter(|row| row_text(row, "collection") == Some(collection))
            else {
                return true;
            };
            let (Some(id), Some(tags)) = (
                row_u64(row, "series_id"),
                row.get_field("tags").and_then(encoded_tags_from_value),
            ) else {
                complete = false;
                return false;
            };
            if tags
                .get(tag_key)
                .is_some_and(|v| wanted.contains(v.as_str()))
            {
                ids.insert(id);
            }
            true
        })
        .ok()?;
    complete.then_some(ids)
}

fn timeseries_tag_field(field: &FieldRef) -> Option<&str> {
    match field {
        FieldRef::TableColumn { table, column } if table == "tags" && !column.is_empty() => {
            Some(column.as_str())
        }
        FieldRef::TableColumn { column, .. } => {
            column.strip_prefix("tags.").filter(|key| !key.is_empty())
        }
        _ => None,
    }
}

fn value_to_tag_index_texts(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::Text(value) => {
            let raw = value.to_string();
            let encoded = encoded_json_tag_probe(&raw);
            if encoded == raw {
                Some(vec![raw])
            } else {
                Some(vec![raw, encoded])
            }
        }
        _ => None,
    }
}

fn encoded_json_tag_probe(value: &str) -> String {
    let mut encoded = String::new();
    encoded.push(crate::runtime::query_exec::TIMESERIES_TAG_JSON_PREFIX);
    encoded.push_str(&crate::json::Value::String(value.to_string()).to_string_compact());
    encoded
}

fn tag_index_row_matches(
    entity: &UnifiedEntity,
    collection: &str,
    tag_key: &str,
    tag_value: &str,
) -> bool {
    entity.data.as_row().is_some_and(|row| {
        row_text(row, "collection").is_some_and(|value| value == collection)
            && row_text(row, "tag_key").is_some_and(|value| value == tag_key)
            && row_text(row, "tag_value").is_some_and(|value| value == tag_value)
    })
}

fn series_ids_value(ids: &[u64]) -> Value {
    Value::Array(
        ids.iter()
            .copied()
            .map(Value::UnsignedInteger)
            .collect::<Vec<_>>(),
    )
}

fn series_ids_from_value(value: &Value) -> Vec<u64> {
    let Value::Array(values) = value else {
        return Vec::new();
    };
    values
        .iter()
        .filter_map(|value| match value {
            Value::UnsignedInteger(value) => Some(*value),
            Value::Integer(value) if *value >= 0 => Some(*value as u64),
            _ => None,
        })
        .collect()
}

fn set_row_field(row: &mut crate::storage::RowData, name: &str, value: Value) {
    if let Some(named) = &mut row.named {
        named.insert(name.to_string(), value);
    }
}

/// Ordinary rows and already hydrated points require no owned entity copy.
pub(crate) fn hydrate_timeseries_entity_ref<'a>(
    store: &crate::storage::unified::UnifiedStore,
    entity: &'a UnifiedEntity,
) -> std::borrow::Cow<'a, UnifiedEntity> {
    let EntityData::TimeSeries(point) = &entity.data else {
        return std::borrow::Cow::Borrowed(entity);
    };
    if !point.tags.is_empty() {
        return std::borrow::Cow::Borrowed(entity);
    }
    let Some(series_id) = point.series_id else {
        return std::borrow::Cow::Borrowed(entity);
    };
    let Some(tags) = kept_series_tags(store, entity.kind.collection(), series_id) else {
        return std::borrow::Cow::Borrowed(entity);
    };
    let mut hydrated = entity.clone();
    if let EntityData::TimeSeries(point) = &mut hydrated.data {
        point.tags = tags;
    }
    std::borrow::Cow::Owned(hydrated)
}

/// The most series whose tags a thread keeps.
const KEPT_SERIES_MAX: usize = 4096;

/// The tags of a stored point, which keeps only the number of its series.
/// `None` when that series is not known. A condition is tested row by row, so
/// the answers are kept until the list of series changes.
pub(crate) fn kept_series_tags(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    series_id: u64,
) -> Option<HashMap<String, String>> {
    if let Some(index) = cached_series_tags(store, collection) {
        return index.by_id.get(&series_id).cloned();
    }
    struct Kept {
        manager: std::sync::Weak<crate::storage::SegmentManager>,
        revisions: SeriesRevision,
        collection: String,
        tags: lru::LruCache<u64, HashMap<String, String>>,
    }
    thread_local! {
        static KEPT: std::cell::RefCell<Option<Kept>> = const { std::cell::RefCell::new(None) };
    }

    let manager = store.get_collection(TIMESERIES_SERIES_COLLECTION)?;
    // In this order: a checkpoint empties the list first and then raises the
    // number, both under one lock.
    let revisions = SeriesRevision::of(&manager);
    let known = KEPT.with_borrow_mut(|kept| {
        if !kept.as_ref().is_some_and(|kept| {
            kept.manager.as_ptr() == Arc::as_ptr(&manager)
                && kept.revisions == revisions
                && kept.collection == collection
        }) {
            *kept = Some(Kept {
                manager: Arc::downgrade(&manager),
                revisions: revisions.clone(),
                collection: collection.to_string(),
                tags: lru::LruCache::new(std::num::NonZeroUsize::new(KEPT_SERIES_MAX)?),
            });
        }
        kept.as_mut()?.tags.get(&series_id).cloned()
    });
    if known.is_some() {
        return known;
    }
    let tags = resolve_timeseries_series_tags(store, collection, series_id)?;
    KEPT.with_borrow_mut(|kept| {
        if let Some(kept) = kept {
            kept.tags.put(series_id, tags.clone());
        }
    });
    Some(tags)
}

/// Load `series_id -> tags` for a single time-series collection in one pass
/// over `red.timeseries.series` so snapshot/digest/replication paths avoid
/// O(N * S) full dictionary scans.
pub(crate) fn load_timeseries_series_tags_map(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) -> RedDBResult<HashMap<u64, HashMap<String, String>>> {
    let mut map = HashMap::new();
    let Some(manager) = store.get_collection(TIMESERIES_SERIES_COLLECTION) else {
        return Ok(map);
    };
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if let Some(row) = entity.data.as_row() {
                if row_text(row, "collection") == Some(collection) {
                    if let (Some(series_id), Some(tags)) = (
                        row_u64(row, "series_id"),
                        row.get_field("tags").and_then(encoded_tags_from_value),
                    ) {
                        map.entry(series_id).or_insert(tags);
                    }
                }
            }
            true
        })
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    Ok(map)
}

pub(crate) fn resolve_timeseries_series_tags(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    series_id: u64,
) -> Option<HashMap<String, String>> {
    let manager = store.get_collection(TIMESERIES_SERIES_COLLECTION)?;
    let rows = series_catalog_rows(&manager, |entity| {
        entity.data.as_row().is_some_and(|row| {
            row_text(row, "collection").is_some_and(|value| value == collection)
                && row_u64(row, "series_id") == Some(series_id)
        })
    })
    .ok()?;
    rows.iter()
        .filter_map(|entity| entity.data.as_row())
        .find_map(|row| row.get_field("tags").and_then(encoded_tags_from_value))
}

fn canonical_timeseries_tags(tags: &HashMap<String, String>) -> String {
    match encoded_timeseries_tags_value(tags) {
        Value::Json(bytes) => String::from_utf8(bytes).unwrap_or_default(),
        _ => "{}".to_string(),
    }
}

fn encoded_timeseries_tags_value(tags: &HashMap<String, String>) -> Value {
    let object = tags
        .iter()
        .map(|(key, value)| (key.clone(), crate::json::Value::String(value.clone())))
        .collect();
    let json = crate::json::Value::Object(object);
    Value::Json(crate::json::to_vec(&json).unwrap_or_default())
}

fn encoded_tags_from_value(value: &Value) -> Option<HashMap<String, String>> {
    let Value::Json(bytes) = value else {
        return None;
    };
    let json: crate::json::Value = crate::json::from_slice(bytes).ok()?;
    let crate::json::Value::Object(object) = json else {
        return None;
    };
    Some(
        object
            .into_iter()
            .filter_map(|(key, value)| match value {
                crate::json::Value::String(value) => Some((key, value)),
                _ => None,
            })
            .collect(),
    )
}

fn row_text<'a>(row: &'a crate::storage::RowData, field: &str) -> Option<&'a str> {
    match row.get_field(field) {
        Some(Value::Text(value)) => Some(value.as_ref()),
        _ => None,
    }
}

fn row_u64(row: &crate::storage::RowData, field: &str) -> Option<u64> {
    match row.get_field(field) {
        Some(Value::UnsignedInteger(value)) => Some(*value),
        Some(Value::Integer(value)) if *value >= 0 => Some(*value as u64),
        _ => None,
    }
}

fn timeseries_max_series_per_collection(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) -> usize {
    let collection_key = format!("storage.time_series.collections.{collection}.max_series");
    latest_usize_config(store, &collection_key)
        .or_else(|| latest_usize_config(store, TIMESERIES_MAX_SERIES_GLOBAL_CONFIG))
        .unwrap_or(DEFAULT_TIMESERIES_MAX_SERIES_PER_COLLECTION)
}

fn latest_usize_config(store: &crate::storage::unified::UnifiedStore, key: &str) -> Option<usize> {
    let manager = store.get_collection("red.config")?;
    let mut newest: Option<(u64, usize)> = None;
    manager.for_each_entity(|entity| {
        let Some(row) = entity.data.as_row() else {
            return true;
        };
        if !row_text(row, "key").is_some_and(|value| value.eq_ignore_ascii_case(key)) {
            return true;
        }
        let Some(value) = row.get_field("value").and_then(value_as_usize) else {
            return true;
        };
        let id = entity.id.raw();
        if newest.is_none_or(|(best_id, _)| id >= best_id) {
            newest = Some((id, value));
        }
        true
    });
    newest.map(|(_, value)| value)
}

fn value_as_usize(value: &Value) -> Option<usize> {
    let value = match value {
        Value::UnsignedInteger(value) => *value,
        Value::Integer(value) if *value >= 0 => *value as u64,
        Value::Float(value) if *value >= 0.0 => *value as u64,
        Value::Text(value) => value.trim().parse().ok()?,
        _ => return None,
    };
    usize::try_from(value).ok()
}

/// The timestamp, the row and the value of one stored point. `time_col` names
/// the time axis; the value column follows the `value` convention.
fn stored_point<'a>(
    entity: &'a UnifiedEntity,
    time_col: &str,
) -> Option<(u64, Option<&'a crate::storage::RowData>, Option<f64>)> {
    match &entity.data {
        EntityData::Row(row) => {
            let ts = row.get_field(time_col).and_then(field_as_u64)?;
            let value = row.get_field("value").and_then(field_as_f64);
            Some((ts, Some(row), value))
        }
        EntityData::TimeSeries(point) => Some((point.timestamp_ns, None, Some(point.value))),
        _ => None,
    }
}

/// Materialise `(timestamp_ns, value)` rows from the entity/row store for
/// the half-open chunk window `[start, end)`, timestamp-ordered. The
/// read-bridge serves row-stored chunks through it (#861).
fn materialize_row_points(
    manager: &crate::storage::unified::SegmentManager,
    time_col: &str,
    start: u64,
    end: u64,
) -> RedDBResult<Vec<(u64, f64)>> {
    let mut points = Vec::new();
    // The same reconciled base + overlay stream as a SQL scan. query_all
    // only visits resident segments after a paged checkpoint.
    manager.try_for_each_entity(usize::MAX, |entity| {
        if let Some((ts, _, value)) = stored_point(entity, time_col) {
            if (start..end).contains(&ts) {
                points.push((ts, value.unwrap_or(0.0)));
            }
        }
        true
    })?;
    points.sort_by_key(|(ts, _)| *ts);
    Ok(points)
}

enum TimeBlock<T> {
    Reading(Vec<(u64, f64)>),
    Built(T),
    NextRead,
}

/// Read the rows once and call `build` with the timestamp-ordered points of
/// each block. `metas` are in time order and do not overlap.
///
/// Rows usually arrive in time order, so a block is built and its points are
/// released as soon as it has the rows that its counter promises. Only a few
/// blocks wait in memory. If more than `buffer_points` values wait, the newest
/// blocks are left for another read. Returns how many reads it took; `observe`
/// sees every row exactly once only if it took one.
fn build_time_blocks<T>(
    manager: &crate::storage::unified::SegmentManager,
    time_col: &str,
    metas: &[crate::storage::timeseries::ChunkMeta],
    buffer_points: usize,
    mut observe: impl FnMut(&crate::storage::RowData),
    mut build: impl FnMut(&crate::storage::timeseries::ChunkMeta, Vec<(u64, f64)>) -> RedDBResult<T>,
) -> RedDBResult<(Vec<T>, usize)> {
    let mut build = |meta, mut points: Vec<(u64, f64)>| {
        points.sort_by_key(|(ts, _)| *ts);
        build(meta, points)
    };
    let mut blocks: Vec<TimeBlock<T>> = metas
        .iter()
        .map(|_| TimeBlock::Reading(Vec::new()))
        .collect();
    let mut reads = 0;
    loop {
        reads += 1;
        #[cfg(test)]
        TIME_BLOCK_READS.with(|c| c.set(c.get().saturating_add(1)));
        let mut waiting = 0;
        let mut limit = buffer_points;
        let mut failed = None;
        // The same reconciled base + overlay stream as a SQL scan.
        manager.try_for_each_entity(usize::MAX, |entity| {
            let Some((ts, row, value)) = stored_point(entity, time_col) else {
                return true;
            };
            let after = metas.partition_point(|meta| meta.id.start_ns <= ts);
            let Some(index) = after.checked_sub(1) else {
                return true;
            };
            let meta = &metas[index];
            if ts >= meta.end_ns_exclusive {
                return true;
            }
            let points = match &mut blocks[index] {
                TimeBlock::Reading(points) => points,
                // An earlier read has all its rows.
                TimeBlock::Built(_) if reads > 1 => return true,
                // It has more rows than its counter says.
                block => {
                    *block = TimeBlock::NextRead;
                    return true;
                }
            };
            if let Some(row) = row {
                observe(row);
            }
            points.push((ts, value.unwrap_or(0.0)));
            waiting += 1;
            // Another read builds a block only at its end: the counter of a
            // block that is read again can be wrong.
            if reads == 1 && points.len() as u64 == meta.row_count {
                waiting -= points.len();
                match build(meta, std::mem::take(points)) {
                    Ok(block) => blocks[index] = TimeBlock::Built(block),
                    Err(err) => {
                        failed = Some(err);
                        return false;
                    }
                }
            } else if waiting > limit {
                let mut open = blocks.iter_mut().filter_map(|block| match block {
                    TimeBlock::Reading(points) if !points.is_empty() => Some((points.len(), block)),
                    _ => None,
                });
                // The oldest one stays, so that every read builds a block.
                open.next();
                match open.next_back() {
                    Some((points, block)) => {
                        *block = TimeBlock::NextRead;
                        waiting -= points;
                    }
                    None => limit = waiting.saturating_mul(2),
                }
            }
            true
        })?;
        if let Some(err) = failed {
            return Err(err);
        }
        let mut complete = true;
        for (meta, block) in metas.iter().zip(&mut blocks) {
            match block {
                TimeBlock::Reading(points) => {
                    *block = TimeBlock::Built(build(meta, std::mem::take(points))?);
                }
                TimeBlock::Built(_) => {}
                TimeBlock::NextRead => {
                    *block = TimeBlock::Reading(Vec::new());
                    complete = false;
                }
            }
        }
        if complete {
            break;
        }
    }
    let blocks = blocks.into_iter().filter_map(|block| match block {
        TimeBlock::Built(block) => Some(block),
        _ => None,
    });
    Ok((blocks.collect(), reads))
}

// A seal is valid only for the exact verified primary image, row layout,
// query semantics and ordered blocks (including their pruning marks).
fn projection_seal(
    image: (u32, [u8; 32]),
    spec: &crate::storage::timeseries::HypertableSpec,
    sealed_chunks: &[&crate::storage::timeseries::ChunkMeta],
    contract: &crate::physical::CollectionContract,
    proof: &SqlProjection,
) -> Option<ProjectionSeal> {
    let mut hash = blake3::Hasher::new_derive_key("RedDB paged SQL projection v1");
    hash.update(&image.0.to_le_bytes());
    hash.update(&image.1);
    // Paged records carry their own names. The manager's inferred column
    // cache is populated by writes and can be empty on a clean reopen.
    hash.update(&contract.version.to_le_bytes());
    hash.update(&(contract.declared_columns.len() as u64).to_le_bytes());
    let fields = contract
        .declared_columns
        .iter()
        .flat_map(|col| [&col.name, &col.data_type]);
    for name in [&spec.name, &spec.time_column].into_iter().chain(fields) {
        hash.update(&(name.len() as u64).to_le_bytes());
        hash.update(name.as_bytes());
    }
    hash.update(&spec.chunk_interval_ns.to_le_bytes());
    hash.update(&proof.rows.to_le_bytes());
    hash.update(&[
        u8::from(proof.sum_exact),
        u8::from(proof.writer_range.is_some()),
    ]);
    if let Some((lo, hi)) = proof.writer_range {
        hash.update(&lo.to_le_bytes());
        hash.update(&hi.to_le_bytes());
    }
    hash.update(&(sealed_chunks.len() as u64).to_le_bytes());
    for (chunk, handle) in sealed_chunks.iter().zip(&proof.blocks) {
        let block = handle.upgrade()?;
        hash.update(&chunk.id.start_ns.to_le_bytes());
        hash.update(&chunk.end_ns_exclusive.to_le_bytes());
        hash.update(&(block.bytes.len() as u64).to_le_bytes());
        hash.update(&block.bytes);
    }
    hash.update(&(proof.unsealed_windows.len() as u64).to_le_bytes());
    for &(u_start, u_end_excl) in &proof.unsealed_windows {
        hash.update(&u_start.to_le_bytes());
        hash.update(&u_end_excl.to_le_bytes());
    }
    Some(ProjectionSeal {
        digest: *hash.finalize().as_bytes(),
        writer_range: proof.writer_range,
        sum_exact: proof.sum_exact,
        value_types: proof.value_types,
    })
}

/// Pin the same source throughout validation. Only a full comparison can
/// issue a new seal. Old databases and unverified trees take that path too.
fn verified_projection(
    runtime: &RedDBRuntime,
    registry: &crate::storage::timeseries::HypertableRegistry,
    spec: &crate::storage::timeseries::HypertableSpec,
    chunks: &[crate::storage::timeseries::ChunkMeta],
    manager: &Arc<crate::storage::unified::SegmentManager>,
    contract: &crate::physical::CollectionContract,
    phase: ProjectionRefresh,
) -> Option<(SqlProjection, Option<ProjectionSeal>)> {
    let backing_revision = manager.has_backing().then(|| manager.backing_revision());
    let pin = if backing_revision.is_some() {
        Some(manager.clean_backing_cut()?)
    } else {
        None
    };
    let mut sealed_chunks: Vec<&crate::storage::timeseries::ChunkMeta> =
        Vec::with_capacity(chunks.len());
    let mut unsealed_windows: Vec<(u64, u64)> = Vec::new();
    for chunk in chunks {
        if chunk.sealed && chunk.columnar_page.is_some() {
            sealed_chunks.push(chunk);
        } else {
            unsealed_windows.push((chunk.id.start_ns, chunk.end_ns_exclusive));
        }
    }
    if sealed_chunks.is_empty() {
        return None;
    }
    let mut proof = SqlProjection {
        source: Arc::downgrade(manager),
        revisions: manager.checkpoint_revisions(),
        backing_revision,
        writer_range: None,
        time_column: spec.time_column.clone(),
        rows: manager.count() as u64,
        sum_exact: true,
        value_types: None,
        blocks: Vec::with_capacity(sealed_chunks.len()),
        unsealed_windows,
    };
    let mut covered = 0u64;
    for chunk in &sealed_chunks {
        let block = registry.shared_block(&chunk.id)?;
        let frame = reddb_file::decode_column_block_frame(&block.bytes).ok()?;
        covered = covered.checked_add(frame.row_count)?;
        proof.blocks.push(Arc::downgrade(&block));
    }
    if covered == 0
        || (proof.unsealed_windows.is_empty() && covered != proof.rows)
        || (!proof.unsealed_windows.is_empty() && covered > proof.rows)
    {
        return None;
    }
    let image = pin.as_ref().and_then(|cut| cut.sealed_primary_image());
    let current = |p: &SqlProjection| {
        manager.checkpoint_revisions() == p.revisions
            && manager.has_backing().then(|| manager.backing_revision()) == backing_revision
    };
    if let (Some(image), Some(saved)) = (image, registry.projection_seal(&spec.name)) {
        proof.writer_range = saved.writer_range;
        proof.sum_exact = saved.sum_exact;
        proof.value_types = saved.value_types;
        if projection_seal(image, spec, &sealed_chunks, contract, &proof)? == saved {
            if current(&proof) {
                hypertable_block_cache::note_projection_hit();
                return Some((proof, None));
            }
            return None;
        }
        proof.writer_range = None;
        proof.sum_exact = true;
    }
    let Some(_scratch) = runtime.try_reserve_query_buffer(manager.count().saturating_mul(128))
    else {
        if let (ProjectionRefresh::Reopen, Some(image)) = (phase, image) {
            hypertable_block_cache::recover_time_bounds(runtime, spec, manager, &proof, image);
        }
        return None;
    };
    #[cfg(test)]
    VERIFIED_PROJECTION_FULL_SCANS.with(|c| c.set(c.get().saturating_add(1)));
    hypertable_block_cache::note_projection_rebuild();
    let mut sum = ExactSumBound::new();
    let mut points = Vec::with_capacity(manager.count());
    let mut bounds =
        image.map(|_| hypertable_block_cache::HypertableFenceLearner::new(&spec.time_column));
    let mut visited = 0u64;
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            visited += 1;
            if visited > proof.rows {
                return false;
            }
            let EntityData::Row(row) = &entity.data else {
                return false;
            };
            let Some(time @ (Value::Integer(_) | Value::BigInt(_))) =
                row.get_field(&spec.time_column)
            else {
                return false;
            };
            let Some(ts) = field_as_u64(time) else {
                return false;
            };
            if !matches!(entity.kind, EntityKind::TableRow { .. })
                || entity.branch_version().is_some()
                || !crate::storage::unified::SegmentManager::scan_entity_visible(None, entity)
                || matches!(row.get_field("body"), Some(Value::Json(_)))
            {
                return false;
            }
            if entity.xmin != 0 {
                let (min, max) = proof.writer_range.get_or_insert((entity.xmin, entity.xmin));
                *min = (*min).min(entity.xmin);
                *max = (*max).max(entity.xmin);
            }
            let value = row.get_field("value");
            proof.sum_exact = proof.sum_exact && value.is_some_and(|v| sum.include(v));
            if let Some(bounds) = &mut bounds {
                bounds.observe_sql_row(entity.id, ts as i64, entity.xmin, entity.xmax);
            }
            points.push((ts, value.and_then(field_as_f64).unwrap_or_default()));
            true
        })
        .ok()?;
    reddb_engine::storage::scan_metrics::record_projection_rows(points.len() as u64);
    if visited != proof.rows || points.is_empty() || points.len() as u64 != proof.rows {
        return None;
    }
    proof.value_types = Some(sum.types());
    points.sort_by_key(|p| p.0);
    let mut remaining = points.as_slice();
    let mut block_idx = 0usize;
    for meta in chunks {
        let n = remaining.partition_point(|p| p.0 < meta.end_ns_exclusive);
        if n > 0 && remaining[0].0 < meta.id.start_ns {
            return None;
        }
        if meta.sealed && meta.columnar_page.is_some() {
            if n == 0 {
                return None;
            }
            let block = proof.blocks.get(block_idx)?.upgrade()?;
            block_idx += 1;
            let mut expected = crate::storage::timeseries::TimeSeriesChunk::with_max_points(
                spec.name.clone(),
                HashMap::new(),
                n,
            );
            for &(ts, value) in &remaining[..n] {
                expected.append(ts, value);
            }
            if !expected
                .matches_columnar(meta.id.start_ns, 0, &block.bytes)
                .ok()?
            {
                return None;
            }
            if block.should_try_lazy_clock_proof()
                && ts_clock_count_enabled()
                && !registry.is_clock_proof_pressure_shed()
            {
                let learned = expected
                    .sorted_timestamps()
                    .and_then(ClockScheduleProof::infer_from_sorted);
                registry.install_block_clock_proof(&block, learned);
            }
        }
        remaining = &remaining[n..];
    }
    if !remaining.is_empty() || block_idx != proof.blocks.len() || !current(&proof) {
        return None;
    }
    if let Some(fence) = bounds.and_then(|bounds| bounds.finish(proof.rows)) {
        manager
            .try_with_pinned_backing(|view| {
                if Some(view.backing_revision()) == backing_revision
                    && view.total_entities() == proof.rows
                    && view.source().sealed_primary_image() == image
                {
                    hypertable_block_cache::cache_verified_fence(
                        &spec.name,
                        &spec.time_column,
                        view,
                        fence,
                    );
                }
                Ok(())
            })
            .ok()?;
    }
    let seal = image.and_then(|id| projection_seal(id, spec, &sealed_chunks, contract, &proof));
    Some((proof, seal))
}

/// Read a row field as a non-negative `u64` timestamp, accepting the
/// integer shapes the INSERT path stores for a time column (#911).
fn field_as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) if *n >= 0 => Some(*n as u64),
        Value::UnsignedInteger(n) => Some(*n),
        _ => None,
    }
}

/// Read a row field as `f64` for the columnar value column (#911).
fn field_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(f) => Some(*f),
        Value::Integer(n) | Value::BigInt(n) => Some(*n as f64),
        Value::UnsignedInteger(n) => Some(*n as f64),
        _ => None,
    }
}

fn save_timeseries_metadata(
    store: &crate::storage::unified::UnifiedStore,
    query: &CreateTimeSeriesQuery,
) -> RedDBResult<()> {
    remove_timeseries_metadata(store, &query.name);
    let _ = store.get_or_create_collection(TIMESERIES_META_COLLECTION);

    let mut fields = HashMap::new();
    fields.insert(
        "kind".to_string(),
        Value::text("timeseries_config".to_string()),
    );
    fields.insert("series".to_string(), Value::text(query.name.clone()));
    fields.insert(
        "retention_ms".to_string(),
        query
            .retention_ms
            .map(Value::UnsignedInteger)
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "chunk_size".to_string(),
        query
            .chunk_size
            .map(|value| Value::UnsignedInteger(value as u64))
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "downsample_policies".to_string(),
        Value::Array(
            query
                .downsample_policies
                .iter()
                .cloned()
                .map(Value::text)
                .collect(),
        ),
    );

    store
        .insert_auto(
            TIMESERIES_META_COLLECTION,
            UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: Arc::from(TIMESERIES_META_COLLECTION),
                    row_id: 0,
                },
                EntityData::Row(crate::storage::RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(fields)),
                    schema: None,
                }),
            ),
        )
        .map_err(|err| RedDBError::Internal(err.to_string()))?;

    Ok(())
}

pub(super) fn remove_timeseries_records(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) {
    remove_timeseries_metadata(store, collection);
    remove_timeseries_series_dictionary(store, collection);
    remove_timeseries_tag_index(store, collection);
}

fn remove_timeseries_metadata(store: &crate::storage::unified::UnifiedStore, series: &str) {
    let Some(manager) = store.get_collection(TIMESERIES_META_COLLECTION) else {
        return;
    };
    let rows = manager.query_all(|entity| {
        entity.data.as_row().is_some_and(|row| {
            row.get_field("series").is_some_and(
                |value| matches!(value, Value::Text(candidate) if &**candidate == series),
            )
        })
    });
    for row in rows {
        let _ = store.delete(TIMESERIES_META_COLLECTION, row.id);
    }
}

fn remove_timeseries_series_dictionary(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) {
    let Some(manager) = store.get_collection(TIMESERIES_SERIES_COLLECTION) else {
        return;
    };
    let rows = manager.query_all(|entity| {
        entity.data.as_row().is_some_and(|row| {
            row.get_field("collection").is_some_and(
                |value| matches!(value, Value::Text(candidate) if &**candidate == collection),
            )
        })
    });
    for row in rows {
        let _ = store.delete(TIMESERIES_SERIES_COLLECTION, row.id);
    }
    *store.timeseries_series_cache.write() = None;
}

fn remove_timeseries_tag_index(store: &crate::storage::unified::UnifiedStore, collection: &str) {
    let Some(manager) = store.get_collection(TIMESERIES_TAG_INDEX_COLLECTION) else {
        return;
    };
    let rows = manager.query_all(|entity| {
        entity.data.as_row().is_some_and(|row| {
            row.get_field("collection").is_some_and(
                |value| matches!(value, Value::Text(candidate) if &**candidate == collection),
            )
        })
    });
    for row in rows {
        let _ = store.delete(TIMESERIES_TAG_INDEX_COLLECTION, row.id);
    }
}

/// Build the contract's [`AnalyticalStorageConfig`] for the automatic
/// projection policy. `time_key` is the column carrying the time axis —
/// the hypertable's declared time column, or the timeseries `timestamp`
/// convention. `None` means the collection explicitly opted out and keeps
/// the row engine.
fn analytical_storage_for(
    columnar: bool,
    time_key: &str,
) -> Option<crate::catalog::AnalyticalStorageConfig> {
    columnar.then(|| crate::catalog::AnalyticalStorageConfig {
        columnar: true,
        time_key: time_key.to_string(),
        order_by_key: None,
    })
}

fn hypertable_collection_contract(
    query: &CreateTimeSeriesQuery,
) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    let time_key = query
        .hypertable
        .as_ref()
        .map(|ht| ht.time_column.as_str())
        .unwrap_or("timestamp");
    crate::physical::CollectionContract {
        graph_contract: None,
        name: query.name.clone(),
        description: None,
        description_generated: false,
        // Table model — rows go through the normal INSERT path,
        // which now calls HypertableRegistry::route after each row
        // lands. Hypertable-specific behaviour (chunk bounds, TTL
        // sweeps) lives on the registry, not the contract.
        declared_model: crate::catalog::CollectionModel::TABLE,
        schema_mode: crate::catalog::SchemaMode::SemiStructured,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: query.retention_ms,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        // Hypertable data is conceptually immutable once the chunk
        // seals. Reject UPDATE / DELETE at parse time and give the
        // operator a clear message instead of silent coalescing.
        append_only: true,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: analytical_storage_for(query.columnar, time_key),

        ai_policy: None,
        stream_config: None,
    }
}

fn timeseries_collection_contract(
    query: &CreateTimeSeriesQuery,
) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: query.name.clone(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::TIME_SERIES,
        schema_mode: crate::catalog::SchemaMode::SemiStructured,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: query.retention_ms,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        // Time-series collections are append-only by nature — the
        // storage model forbids in-place UPDATE already, so the flag
        // makes the catalog honest rather than changing semantics.
        append_only: true,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        // `WITH SESSION_KEY <col> SESSION_GAP <duration>` from the
        // CREATE TIMESERIES DDL becomes the default partition/gap
        // pairing for the SESSIONIZE operator (slice 2+). Stored on
        // the contract so a restart preserves the values without an
        // extra metadata side-table.
        session_key: query.session_key.clone(),
        session_gap_ms: query.session_gap_ms,
        retention_duration_ms: None,
        retention_column: None,
        // Plain timeseries store points under the `timestamp` axis
        // convention (the `value` column carries the measurement).
        analytical_storage: analytical_storage_for(query.columnar, "timestamp"),

        ai_policy: None,
        stream_config: None,
    }
}

fn current_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

/// Generation-keyed 256-row physical block fences for backed Hypertables (`B-79b`).
///
/// - Zero eager write/append tax: fences are learned inline during the first
///   eligible scan or lazily on the first Top-K query.
/// - Stores ONLY copied value-type cut metadata (never holds an `Arc` or `Weak`
///   reference to `backing.source`, because `Arc::get_mut` requires both
///   `strong_count == 1` and `weak_count == 0`), so `backing_is_free() == true`
///   and incremental delta checkpoints remain completely unimpeded.
/// - Strictly uses `i64` timestamps (never `f64`) so nanosecond timestamps
///   around `1.7e18` never suffer precision loss.
pub(crate) mod hypertable_block_cache {
    use crate::storage::query::planner::hypertable_pruning::{
        necessary_time_bounds, pruning_time_filter, NecessaryTimeBounds,
    };
    use crate::storage::timeseries::HypertableSpec;
    use crate::storage::unified::ts_block_summary::TS_BLOCK_ROWS;
    use crate::storage::{EntityData, EntityId, UnifiedEntity};
    use parking_lot::Mutex;
    use reddb_engine::storage::entity_codec::{
        GroupAggProjectionSpec, LeafVocabCache, ProjectedRowOutcome, MAX_PROJECTED_AGG_SLOTS,
    };
    use reddb_engine::storage::error::StoreError;
    use reddb_engine::storage::manager::PinnedBackingView;
    use reddb_engine::storage::metadata_codec::SealedTimeFilter;
    use reddb_rql::ast::{Filter, TableQuery};
    use reddb_types::Value;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
    use std::sync::{Arc, LazyLock};

    const MAX_CACHED_FENCES: usize = 64;
    const MIN_BLOCKS_FOR_SKIP: usize = 4;
    const TOPK_AUTO_DISABLE_MIN_BLOCKS: usize = 8;
    const TOPK_AUTO_DISABLE_STREAK: u32 = 2;

    /// Compact 32-byte physical block summary covering up to `TS_BLOCK_ROWS`
    /// contiguous physical records in a backed Hypertable base tree.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct PhysicalTimeBlock {
        pub first_id: EntityId,
        pub last_id: EntityId,
        pub min_ts: i64,
        pub max_ts: i64,
        pub prefix_max_ts: i64,
        pub row_count: u16,
    }

    #[derive(Debug)]
    struct SampleLocation {
        id: EntityId,
        timestamp: i64,
        series: Option<u64>,
    }

    #[derive(Debug)]
    pub(crate) struct HypertableBlockFence {
        pub blocks: Vec<PhysicalTimeBlock>,
        _reservation: Option<crate::runtime::memory_admission::QueryBufferReservation>,
        pub total_rows: u64,
        recent: Vec<SampleLocation>,
        countable: bool,
        writers: Option<(u64, u64)>,
        top_k_low_prune_streak: AtomicU32,
        top_k_auto_disabled: AtomicBool,
    }

    impl HypertableBlockFence {
        pub(crate) fn recent_span(
            &self,
            block: &PhysicalTimeBlock,
            window: Option<(i64, i64)>,
            series: Option<&std::collections::HashSet<u64>>,
            k: usize,
        ) -> Option<(EntityId, EntityId, i64)> {
            if self.recent.first()?.id > block.first_id || k > usize::from(block.row_count) {
                return None;
            }
            let start = self.recent.partition_point(|row| row.id < block.first_id);
            let rows = self
                .recent
                .get(start..start + usize::from(block.row_count))?;
            if rows.first()?.id != block.first_id
                || rows.last()?.id != block.last_id
                || !rows.is_sorted_by_key(|row| row.timestamp)
            {
                return None;
            }
            let mut eligible = rows.iter().rev().filter(|row| {
                window.is_none_or(|(lo, hi)| (lo..=hi).contains(&row.timestamp))
                    && series.is_none_or(|ids| row.series.is_some_and(|id| ids.contains(&id)))
            });
            let last = eligible.next()?;
            let kth = if k == 1 {
                last
            } else {
                eligible.nth(k.checked_sub(2)?)?
            };
            let first = rows.partition_point(|row| row.timestamp < kth.timestamp);
            Some((rows[first].id, last.id, kth.timestamp))
        }

        pub(crate) fn covers_count(
            &self,
            base_rows: u64,
            snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
        ) -> bool {
            self.countable
                && self.total_rows == base_rows
                && snapshot.is_none_or(|ctx| {
                    self.writers.is_none_or(|(lo, hi)| {
                        ctx.manager.snapshot_covers_count(&ctx.snapshot, lo, hi)
                    })
                })
        }

        pub(crate) fn is_top_k_auto_disabled(&self) -> bool {
            self.top_k_auto_disabled.load(Ordering::Relaxed)
        }

        pub(crate) fn record_top_k_selectivity(&self, blocks_skipped: usize) -> bool {
            let total = self.blocks.len();
            if total < TOPK_AUTO_DISABLE_MIN_BLOCKS {
                return false;
            }
            if blocks_skipped.saturating_mul(4) < total {
                let streak = self.top_k_low_prune_streak.fetch_add(1, Ordering::Relaxed) + 1;
                if streak >= TOPK_AUTO_DISABLE_STREAK {
                    self.top_k_auto_disabled.store(true, Ordering::Relaxed);
                    TELEMETRY.topk_auto_disabled.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
            } else {
                self.top_k_low_prune_streak.store(0, Ordering::Relaxed);
            }
            false
        }
    }

    /// Copied value-type cache identity for one immutable backed Hypertable cut.
    /// Never holds `Arc` or `Weak` references to `backing.source`.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct HypertableFenceKey {
        source_addr: usize,
        table_name: String,
        time_column: String,
        backing_root_page: u32,
        backing_revision: u64,
        total_entities: u64,
        sealed_image: (u32, [u8; 32]),
    }

    impl HypertableFenceKey {
        fn from_view(
            table_name: &str,
            time_column: &str,
            view: &PinnedBackingView<'_>,
        ) -> Option<Self> {
            let sealed_image = view.source().sealed_primary_image()?;
            Some(Self {
                source_addr: Arc::as_ptr(view.source()) as *const () as usize,
                table_name: table_name.to_string(),
                time_column: time_column.to_string(),
                backing_root_page: view.root_page(),
                backing_revision: view.backing_revision(),
                total_entities: view.total_entities(),
                sealed_image,
            })
        }
    }

    struct CachedFenceEntry {
        key: HypertableFenceKey,
        fence: Arc<HypertableBlockFence>,
    }

    static FENCE_CACHE: LazyLock<Mutex<Vec<CachedFenceEntry>>> =
        LazyLock::new(|| Mutex::new(Vec::new()));

    #[derive(Default)]
    struct TelemetryCounters {
        agg_fences_learned: AtomicU64,
        agg_fence_admitted: AtomicU64,
        agg_fence_rejected_selectivity: AtomicU64,
        agg_blocks_total: AtomicU64,
        agg_blocks_skipped: AtomicU64,
        agg_cursor_seeks: AtomicU64,
        topk_fences_learned: AtomicU64,
        topk_admitted: AtomicU64,
        topk_blocks_total: AtomicU64,
        topk_blocks_skipped: AtomicU64,
        topk_early_stops: AtomicU64,
        topk_auto_disabled: AtomicU64,
        projection_hits: AtomicU64,
        projection_rebuilds: AtomicU64,
    }

    static TELEMETRY: TelemetryCounters = TelemetryCounters {
        agg_fences_learned: AtomicU64::new(0),
        agg_fence_admitted: AtomicU64::new(0),
        agg_fence_rejected_selectivity: AtomicU64::new(0),
        agg_blocks_total: AtomicU64::new(0),
        agg_blocks_skipped: AtomicU64::new(0),
        agg_cursor_seeks: AtomicU64::new(0),
        topk_fences_learned: AtomicU64::new(0),
        topk_admitted: AtomicU64::new(0),
        topk_blocks_total: AtomicU64::new(0),
        topk_blocks_skipped: AtomicU64::new(0),
        topk_early_stops: AtomicU64::new(0),
        topk_auto_disabled: AtomicU64::new(0),
        projection_hits: AtomicU64::new(0),
        projection_rebuilds: AtomicU64::new(0),
    };

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(crate) struct TelemetrySnapshot {
        pub agg_fences_learned: u64,
        pub agg_fence_admitted: u64,
        pub agg_fence_rejected_selectivity: u64,
        pub agg_blocks_total: u64,
        pub agg_blocks_skipped: u64,
        pub agg_cursor_seeks: u64,
        pub topk_fences_learned: u64,
        pub topk_admitted: u64,
        pub topk_blocks_total: u64,
        pub topk_blocks_skipped: u64,
        pub topk_early_stops: u64,
        pub topk_auto_disabled: u64,
        pub projection_hits: u64,
        pub projection_rebuilds: u64,
    }

    impl TelemetrySnapshot {
        /// Total physical time blocks evaluated across hypertable aggregate and
        /// top-K zone-map pruning runs (`B-79` / `B-113`).
        pub(crate) fn zone_blocks_total(&self) -> u64 {
            self.agg_blocks_total.saturating_add(self.topk_blocks_total)
        }

        /// Surviving candidate physical blocks scanned after zone-map skipping
        /// (`B-79` / `B-113`).
        pub(crate) fn zone_blocks_candidate_total(&self) -> u64 {
            self.agg_blocks_total
                .saturating_sub(self.agg_blocks_skipped)
                .saturating_add(
                    self.topk_blocks_total
                        .saturating_sub(self.topk_blocks_skipped),
                )
        }
    }

    pub(crate) fn telemetry_snapshot() -> TelemetrySnapshot {
        TelemetrySnapshot {
            agg_fences_learned: TELEMETRY.agg_fences_learned.load(Ordering::Relaxed),
            agg_fence_admitted: TELEMETRY.agg_fence_admitted.load(Ordering::Relaxed),
            agg_fence_rejected_selectivity: TELEMETRY
                .agg_fence_rejected_selectivity
                .load(Ordering::Relaxed),
            agg_blocks_total: TELEMETRY.agg_blocks_total.load(Ordering::Relaxed),
            agg_blocks_skipped: TELEMETRY.agg_blocks_skipped.load(Ordering::Relaxed),
            agg_cursor_seeks: TELEMETRY.agg_cursor_seeks.load(Ordering::Relaxed),
            topk_fences_learned: TELEMETRY.topk_fences_learned.load(Ordering::Relaxed),
            topk_admitted: TELEMETRY.topk_admitted.load(Ordering::Relaxed),
            topk_blocks_total: TELEMETRY.topk_blocks_total.load(Ordering::Relaxed),
            topk_blocks_skipped: TELEMETRY.topk_blocks_skipped.load(Ordering::Relaxed),
            topk_early_stops: TELEMETRY.topk_early_stops.load(Ordering::Relaxed),
            topk_auto_disabled: TELEMETRY.topk_auto_disabled.load(Ordering::Relaxed),
            projection_hits: TELEMETRY.projection_hits.load(Ordering::Relaxed),
            projection_rebuilds: TELEMETRY.projection_rebuilds.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn note_projection_hit() {
        TELEMETRY.projection_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_projection_rebuild() {
        TELEMETRY
            .projection_rebuilds
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_agg_admitted(total_blocks: usize, skipped_blocks: usize, seeks: usize) {
        TELEMETRY.agg_fence_admitted.fetch_add(1, Ordering::Relaxed);
        TELEMETRY
            .agg_blocks_total
            .fetch_add(total_blocks as u64, Ordering::Relaxed);
        TELEMETRY
            .agg_blocks_skipped
            .fetch_add(skipped_blocks as u64, Ordering::Relaxed);
        TELEMETRY
            .agg_cursor_seeks
            .fetch_add(seeks as u64, Ordering::Relaxed);
    }

    pub(crate) fn note_agg_rejected_selectivity() {
        TELEMETRY
            .agg_fence_rejected_selectivity
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_topk_run(total_blocks: usize, skipped_blocks: usize, early_stopped: bool) {
        TELEMETRY.topk_admitted.fetch_add(1, Ordering::Relaxed);
        TELEMETRY
            .topk_blocks_total
            .fetch_add(total_blocks as u64, Ordering::Relaxed);
        TELEMETRY
            .topk_blocks_skipped
            .fetch_add(skipped_blocks as u64, Ordering::Relaxed);
        if early_stopped {
            TELEMETRY.topk_early_stops.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Derive a pruning-only [`SealedTimeFilter`] from `WHERE` (safe whenever
    /// callers re-evaluate the full residual predicate on surviving rows).
    pub(crate) fn pruning_time_filter_for_query<'a>(
        spec: &'a HypertableSpec,
        query: &TableQuery,
        filter: &Filter,
    ) -> Option<SealedTimeFilter<'a>> {
        if crate::runtime::function_budget::stored_function_active() {
            return None;
        }
        let col = spec.time_column.as_str();
        if matches!(
            col,
            "rid"
                | "entity_id"
                | "rcreated_at"
                | "created_at"
                | "rupdated_at"
                | "updated_at"
                | "red_sequence_id"
                | "rcollection"
                | "red_collection"
                | "rkind"
                | "red_kind"
                | "row_id"
        ) || col.contains('.')
            || col
                .strip_prefix('c')
                .is_some_and(|s| s.parse::<usize>().is_ok())
        {
            return None;
        }
        let alias = query.alias.as_deref().unwrap_or(&query.table);
        pruning_time_filter(spec, alias, filter).map(|pf| pf.filter)
    }

    /// Extract exact `i64` inclusive `[low, high]` necessary time bounds from
    /// `filter` for block skipping. Returns `Some(None)` if the bounds are
    /// proven empty (`low > high` or completely outside `i64`), `Some(Some((lo, hi)))`
    /// for a non-empty `i64` window, or `None` when no safe time bound exists.
    pub(crate) fn necessary_i64_time_window(
        filter: &Filter,
        time_column: &str,
        qualifier: &str,
    ) -> Option<Option<(i64, i64)>> {
        let NecessaryTimeBounds { low, high, .. } =
            necessary_time_bounds(filter, time_column, qualifier)?;
        if low > high || high < i128::from(i64::MIN) || low > i128::from(i64::MAX) {
            return Some(None);
        }
        let lo = low.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        let hi = high.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        Some(Some((lo, hi)))
    }

    /// Strictly extract an exact `i64` timestamp from `entity` without ever
    /// converting through `f64` (preserving exact ±1 ns fidelity at `1.7e18`).
    #[inline]
    pub(crate) fn extract_exact_i64_timestamp(
        entity: &UnifiedEntity,
        time_column: &str,
    ) -> Option<i64> {
        match &entity.data {
            EntityData::Row(row) => match row.get_field(time_column)? {
                Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) | Value::Duration(n) => {
                    Some(*n)
                }
                Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
                _ => None,
            },
            EntityData::TimeSeries(point) => {
                if time_column == "timestamp" || time_column == "ts" {
                    i64::try_from(point.timestamp_ns).ok()
                } else {
                    match point.fields.get(time_column)? {
                        Value::Integer(n)
                        | Value::BigInt(n)
                        | Value::Timestamp(n)
                        | Value::Duration(n) => Some(*n),
                        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
                        _ => None,
                    }
                }
            }
            _ => None,
        }
    }

    /// Inline 256-row physical block learner used during the first eligible scan.
    pub(crate) struct HypertableFenceLearner<'a> {
        time_column: &'a str,
        blocks: Vec<PhysicalTimeBlock>,
        recent: std::collections::VecDeque<SampleLocation>,
        cur_first_id: Option<EntityId>,
        cur_last_id: EntityId,
        cur_min_ts: i64,
        cur_max_ts: i64,
        cur_count: u16,
        prefix_max_ts: i64,
        prev_id: Option<EntityId>,
        total_rows: u64,
        valid: bool,
        countable: bool,
        writers: Option<(u64, u64)>,
    }

    impl<'a> HypertableFenceLearner<'a> {
        pub(crate) fn new(time_column: &'a str) -> Self {
            Self {
                time_column,
                blocks: Vec::new(),
                recent: std::collections::VecDeque::new(),
                cur_first_id: None,
                cur_last_id: EntityId::new(0),
                cur_min_ts: i64::MAX,
                cur_max_ts: i64::MIN,
                cur_count: 0,
                prefix_max_ts: i64::MIN,
                prev_id: None,
                total_rows: 0,
                valid: true,
                countable: true,
                writers: None,
            }
        }

        #[inline]
        pub(crate) fn observe(&mut self, entity: &UnifiedEntity) {
            if !self.valid {
                return;
            }
            let Some(ts) = extract_exact_i64_timestamp(entity, self.time_column) else {
                self.valid = false;
                return;
            };
            if self.countable {
                self.countable = ts >= 0
                    && matches!(entity.kind, crate::storage::EntityKind::TableRow { .. })
                    && matches!(&entity.data, EntityData::Row(row)
                        if matches!(row.get_field(self.time_column), Some(Value::Integer(_) | Value::BigInt(_)))
                            && !matches!(row.get_field("body"), Some(Value::Json(_))))
                    && entity.branch_version().is_none()
                    && crate::storage::unified::SegmentManager::scan_entity_visible(None, entity);
            }
            if let EntityData::TimeSeries(point) = &entity.data {
                if self.recent.len() == 2 * TS_BLOCK_ROWS {
                    self.recent.pop_front();
                }
                self.recent.push_back(SampleLocation {
                    id: entity.id,
                    timestamp: ts,
                    series: point.series_id,
                });
            } else {
                self.recent.clear();
            }
            self.observe_time(entity.id, ts, entity.xmin);
        }

        pub(super) fn observe_sql_row(&mut self, id: EntityId, ts: i64, xmin: u64, xmax: u64) {
            self.countable &= ts >= 0 && xmax == 0;
            self.recent.clear();
            self.observe_time(id, ts, xmin);
        }

        fn observe_time(&mut self, id: EntityId, ts: i64, xmin: u64) {
            if self.prev_id.is_some_and(|prev| id <= prev) {
                self.valid = false;
                return;
            }
            self.prev_id = Some(id);
            if self.countable && xmin != 0 {
                let (lo, hi) = self.writers.get_or_insert((xmin, xmin));
                *lo = (*lo).min(xmin);
                *hi = (*hi).max(xmin);
            }
            self.total_rows = self.total_rows.saturating_add(1);
            if self.cur_first_id.is_none() {
                self.cur_first_id = Some(id);
                self.cur_min_ts = ts;
                self.cur_max_ts = ts;
            } else {
                if ts < self.cur_min_ts {
                    self.cur_min_ts = ts;
                }
                if ts > self.cur_max_ts {
                    self.cur_max_ts = ts;
                }
            }
            self.cur_last_id = id;
            self.cur_count = self.cur_count.saturating_add(1);
            if usize::from(self.cur_count) >= TS_BLOCK_ROWS {
                self.flush_block();
            }
        }

        fn flush_block(&mut self) {
            if let Some(first_id) = self.cur_first_id.take() {
                let block = PhysicalTimeBlock {
                    first_id,
                    last_id: self.cur_last_id,
                    min_ts: self.cur_min_ts,
                    max_ts: self.cur_max_ts,
                    prefix_max_ts: self.prefix_max_ts,
                    row_count: self.cur_count,
                };
                if block.max_ts > self.prefix_max_ts {
                    self.prefix_max_ts = block.max_ts;
                }
                self.blocks.push(block);
                self.cur_min_ts = i64::MAX;
                self.cur_max_ts = i64::MIN;
                self.cur_count = 0;
            }
        }

        pub(crate) fn total_rows(&self) -> u64 {
            self.total_rows
        }

        pub(crate) fn finish(self, expected_rows: u64) -> Option<HypertableBlockFence> {
            self.finish_in_range(expected_rows, expected_rows)
        }

        pub(crate) fn finish_in_range(
            mut self,
            min_rows: u64,
            max_rows: u64,
        ) -> Option<HypertableBlockFence> {
            if !self.valid
                || self.total_rows < min_rows
                || self.total_rows > max_rows
                || self.total_rows == 0
            {
                return None;
            }
            self.flush_block();
            if self.blocks.is_empty() {
                return None;
            }
            Some(HypertableBlockFence {
                blocks: self.blocks,
                _reservation: None,
                total_rows: self.total_rows,
                recent: self.recent.into(),
                countable: self.countable,
                writers: self.writers,
                top_k_low_prune_streak: AtomicU32::new(0),
                top_k_auto_disabled: AtomicBool::new(false),
            })
        }
    }

    pub(crate) fn lookup_cached_fence(
        table_name: &str,
        time_column: &str,
        view: &PinnedBackingView<'_>,
    ) -> Option<Arc<HypertableBlockFence>> {
        let key = HypertableFenceKey::from_view(table_name, time_column, view)?;
        let cache = FENCE_CACHE.lock();
        let hit = cache.iter().find_map(|entry| {
            if entry.key == key {
                Some(Arc::clone(&entry.fence))
            } else {
                None
            }
        });
        if hit.is_some() {
            TELEMETRY.projection_hits.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    pub(crate) fn store_cached_fence(
        table_name: &str,
        time_column: &str,
        view: &PinnedBackingView<'_>,
        fence: HypertableBlockFence,
        from_agg: bool,
    ) -> Arc<HypertableBlockFence> {
        let arc = Arc::new(fence);
        let Some(key) = HypertableFenceKey::from_view(table_name, time_column, view) else {
            return arc;
        };
        cache_fence(key, Arc::clone(&arc));
        if from_agg {
            TELEMETRY.agg_fences_learned.fetch_add(1, Ordering::Relaxed);
        } else {
            TELEMETRY
                .topk_fences_learned
                .fetch_add(1, Ordering::Relaxed);
        }
        note_projection_rebuild();
        arc
    }

    pub(super) fn cache_verified_fence(
        table_name: &str,
        time_column: &str,
        view: &PinnedBackingView<'_>,
        fence: HypertableBlockFence,
    ) {
        if let Some(key) = HypertableFenceKey::from_view(table_name, time_column, view) {
            cache_fence(key, Arc::new(fence));
        }
    }

    fn cache_fence(key: HypertableFenceKey, fence: Arc<HypertableBlockFence>) {
        let mut cache = FENCE_CACHE.lock();
        cache.retain(|entry| {
            !(entry.key == key
                || (entry.key.source_addr == key.source_addr
                    && entry.key.table_name == key.table_name
                    && entry.key.time_column == key.time_column))
        });
        if cache.len() >= MAX_CACHED_FENCES {
            cache.remove(0);
        }
        cache.push(CachedFenceEntry { key, fence });
    }

    pub(super) fn recover_time_bounds(
        runtime: &crate::RedDBRuntime,
        spec: &HypertableSpec,
        manager: &crate::storage::unified::SegmentManager,
        proof: &super::SqlProjection,
        image: (u32, [u8; 32]),
    ) {
        let Ok(rows) = usize::try_from(proof.rows) else {
            return;
        };
        let blocks = rows.div_ceil(TS_BLOCK_ROWS);
        let bytes = blocks.saturating_mul(std::mem::size_of::<PhysicalTimeBlock>());
        let Some(reservation) = runtime.try_reserve_query_buffer(bytes) else {
            return;
        };
        let _ = manager.try_with_pinned_backing(|view| {
            if Some(view.backing_revision()) != proof.backing_revision
                || view.total_entities() != proof.rows
                || view.source().sealed_primary_image() != Some(image)
                || lookup_cached_fence(&spec.name, &spec.time_column, view).is_some()
            {
                return Ok(());
            }
            let mut learner = HypertableFenceLearner::new(&spec.time_column);
            if learner.blocks.try_reserve_exact(blocks).is_err() {
                return Ok(());
            }
            if let Some(mut fence) = read_fence(view, learner, || false)? {
                fence._reservation = Some(reservation);
                cache_verified_fence(&spec.name, &spec.time_column, view, fence);
                note_projection_rebuild();
            }
            Ok(())
        });
    }

    /// Lazily build a [`HypertableBlockFence`] from an immutable pinned backing
    /// base tree (zero eager write tax; called on cache miss for Top-K).
    pub(crate) fn get_or_build_fence_for_topk(
        table_name: &str,
        time_column: &str,
        view: &PinnedBackingView<'_>,
        cancelled: impl FnMut() -> bool,
    ) -> Result<Option<Arc<HypertableBlockFence>>, StoreError> {
        if let Some(existing) = lookup_cached_fence(table_name, time_column, view) {
            return Ok(Some(existing));
        }
        let learner = HypertableFenceLearner::new(time_column);
        Ok(read_fence(view, learner, cancelled)?
            .map(|fence| store_cached_fence(table_name, time_column, view, fence, false)))
    }

    fn read_fence(
        view: &PinnedBackingView<'_>,
        mut learner: HypertableFenceLearner<'_>,
        mut cancelled: impl FnMut() -> bool,
    ) -> Result<Option<HypertableBlockFence>, StoreError> {
        use reddb_file::native_value::BorrowedGroupValue;

        let mut agg_col_names = [""; MAX_PROJECTED_AGG_SLOTS];
        agg_col_names[0] = "body";
        let spec = GroupAggProjectionSpec {
            group_col_name: learner.time_column,
            group_col_idx: None,
            agg_col_names,
            agg_col_indices: [None; MAX_PROJECTED_AGG_SLOTS],
            agg_slot_count: 1,
            compared_slots: 1,
            exact_slots: 0,
        };
        let mut vocab = LeafVocabCache::default();
        let limit = view.read_bytes_max();
        let mut decode = view.base_record_decoder(limit);
        let mut cursor = view.source().cursor()?;
        loop {
            if learner.cur_count == 0 && cancelled() {
                return Ok(None);
            }
            let visited = cursor.visit_next_record_payload(limit, &mut |id, payload| {
                if learner.total_rows >= view.total_entities() {
                    learner.valid = false;
                    return Ok(());
                }
                if let ProjectedRowOutcome::Projected(row) =
                    view.project_base_record(id, &payload, limit, &spec, &mut vocab)?
                {
                    if let BorrowedGroupValue::Int(ts) | BorrowedGroupValue::BigInt(ts) =
                        row.group_value
                    {
                        learner.observe_sql_row(id, ts, row.xmin, row.xmax);
                        return Ok(());
                    }
                }
                learner.observe(&decode(&payload.to_owned_record(id))?);
                Ok(())
            })?;
            if !visited {
                break;
            }
            if !learner.valid {
                return Ok(None);
            }
        }
        Ok(learner.finish(view.total_entities()))
    }

    /// Coalesced physical ID ranges selected by a time window `[low_ts, high_ts]`.
    pub(crate) struct WindowedBlockPlan {
        pub spans: Vec<(EntityId, EntityId)>,
        pub counted_rows: u64,
        pub total_blocks: usize,
        pub intersected_blocks: usize,
        pub skipped_blocks: usize,
    }

    /// Pre-committed admission gate (`4 * intersected <= 3 * total`) and
    /// adjacent-block range coalescing for windowed `GROUP BY` scans.
    pub(crate) fn plan_windowed_block_spans(
        fence: &HypertableBlockFence,
        low_ts: i64,
        high_ts: i64,
        count_whole_blocks: bool,
    ) -> Option<WindowedBlockPlan> {
        let total_blocks = fence.blocks.len();
        if total_blocks < MIN_BLOCKS_FOR_SKIP {
            return None;
        }
        let covered = |block: &PhysicalTimeBlock| {
            count_whole_blocks && low_ts <= block.min_ts && block.max_ts <= high_ts
        };
        let mut counted_rows = 0;
        let mut intersected_blocks = 0usize;
        for block in &fence.blocks {
            if covered(block) {
                counted_rows += u64::from(block.row_count);
            } else if block.max_ts >= low_ts && block.min_ts <= high_ts {
                intersected_blocks += 1;
            }
        }
        if intersected_blocks.saturating_mul(4) > total_blocks.saturating_mul(3) {
            note_agg_rejected_selectivity();
            return None;
        }
        let mut spans: Vec<(EntityId, EntityId)> = Vec::new();
        let mut in_span: Option<(EntityId, EntityId)> = None;
        for block in &fence.blocks {
            if !covered(block) && block.max_ts >= low_ts && block.min_ts <= high_ts {
                match in_span {
                    Some((first, _)) => in_span = Some((first, block.last_id)),
                    None => in_span = Some((block.first_id, block.last_id)),
                }
            } else if let Some(span) = in_span.take() {
                spans.push(span);
            }
        }
        if let Some(span) = in_span {
            spans.push(span);
        }
        Some(WindowedBlockPlan {
            spans,
            counted_rows,
            total_blocks,
            intersected_blocks,
            skipped_blocks: total_blocks.saturating_sub(intersected_blocks),
        })
    }
}

#[cfg(test)]
mod hydration_tests {
    use super::*;

    fn host_posting(runtime: &RedDBRuntime) -> UnifiedEntity {
        let store = runtime.db().store();
        let manager = store
            .get_collection(TIMESERIES_TAG_INDEX_COLLECTION)
            .unwrap();
        let value = encoded_json_tag_probe("a");
        let mut rows = series_catalog_rows(&manager, |entity| {
            tag_index_row_matches(entity, "latency", "host", &value)
        })
        .unwrap();
        assert_eq!(rows.len(), 1);
        rows.pop().unwrap()
    }

    fn posted_ids(runtime: &RedDBRuntime) -> Vec<u64> {
        let posting = host_posting(runtime);
        let row = posting.data.as_row().unwrap();
        series_ids_from_value(row.get_field("series_ids").unwrap())
    }

    #[test]
    fn partial_legacy_tag_posting_cannot_hide_matches_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-posting.rdb");
        let open = || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
        {
            let runtime = open();
            runtime.execute_query("CREATE TIMESERIES latency").unwrap();
            runtime
                .execute_query(
                    r#"INSERT INTO latency (metric,value,tags,timestamp)
                       VALUES ('cpu',1,{"host":"a"},1796601600000000000)"#,
                )
                .unwrap();
            let partial = host_posting(&runtime);
            runtime
                .execute_query(
                    r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES
                       ('io',2,{"host":"a"},1796601601000000000),
                       ('net',3,{"host":"b"},1796601602000000000)"#,
                )
                .unwrap();
            assert_eq!(posted_ids(&runtime), [0, 1]);
            // Reproduce an old file with only the first posting persisted.
            let store = runtime.db().store();
            store
                .get_collection(TIMESERIES_TAG_INDEX_COLLECTION)
                .unwrap()
                .update(partial.clone())
                .unwrap();
            store
                .persist_entity_refs_to_pager_wal_only(TIMESERIES_TAG_INDEX_COLLECTION, &[&partial])
                .unwrap();
            runtime.checkpoint().unwrap();
        }
        let runtime = open();
        assert_eq!(posted_ids(&runtime), [0]);
        for predicate in ["tags.host = 'a'", "tags.host IN ('a','absent')"] {
            let source = format!("FROM latency WHERE {predicate}");
            let rows = runtime
                .execute_query(&format!("SELECT metric {source}"))
                .unwrap();
            let metrics = rows
                .result
                .records
                .iter()
                .map(|r| r.get("metric").unwrap().clone())
                .collect::<Vec<_>>();
            assert_eq!(metrics.len(), 2);
            assert!(metrics.contains(&Value::text("cpu")));
            assert!(metrics.contains(&Value::text("io")));
            let count = runtime
                .execute_query(&format!("SELECT COUNT(*) AS n {source}"))
                .unwrap();
            assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(2)));
        }
        assert_eq!(posted_ids(&runtime), [0]);
    }

    #[test]
    fn shared_tag_keeps_all_series_after_reopen() {
        verify_shared_tag_after_reopen(false);
        verify_shared_tag_after_reopen(true);
    }

    fn verify_shared_tag_after_reopen(cluster: bool) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared-tags.rdb");
        let open = || {
            let mut options = crate::RedDBOptions::persistent(&path);
            if cluster {
                options = options
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .unwrap();
            }
            RedDBRuntime::with_options(options).unwrap()
        };
        {
            let runtime = open();
            runtime.execute_query("CREATE TIMESERIES latency").unwrap();
            if cluster {
                // Keep only the schema in the checkpoint and recover both points from WAL.
                runtime.checkpoint().unwrap();
            }
            runtime
                .execute_query(
                    r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES
                       ('cpu',1,{"host":"a"},1796601600000000000),
                       ('io',2,{"host":"a"},1796601601000000000)"#,
                )
                .unwrap();
        }
        let runtime = open();
        assert_eq!(posted_ids(&runtime), [0, 1]);
        for query in [
            "SELECT value FROM latency",
            "SELECT value FROM latency WHERE tags.host = 'a'",
        ] {
            let rows = runtime.execute_query(query).unwrap();
            assert_eq!(rows.result.records.len(), 2, "cluster={cluster} {query}");
        }
        runtime
            .execute_query(
                r#"INSERT INTO latency (metric,value,tags,timestamp)
                   VALUES ('net',3,{"host":"a"},1796601602000000000)"#,
            )
            .unwrap();
        let rows = runtime
            .execute_query("SELECT value FROM latency WHERE tags.host = 'a'")
            .unwrap();
        assert_eq!(rows.result.records.len(), 3, "cluster={cluster}");
    }

    #[test]
    fn concurrent_series_ids_keep_their_tags_and_index_membership() {
        let store = crate::storage::UnifiedStore::new();
        let start = std::sync::Barrier::new(8);
        let ids = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for i in 0..8 {
                let (store, start) = (&store, &start);
                handles.push(scope.spawn(move || {
                    let tags = HashMap::from([
                        ("region".to_string(), "south".to_string()),
                        ("host".to_string(), (i % 4).to_string()),
                    ]);
                    start.wait();
                    let id = intern_timeseries_series(store, "cpu", "busy", &tags).unwrap();
                    (id, tags)
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        let mut distinct = HashSet::new();
        for (id, tags) in ids {
            assert_eq!(
                resolve_timeseries_series_tags(&store, "cpu", id),
                Some(tags)
            );
            distinct.insert(id);
        }
        assert_eq!(distinct.len(), 4);
        assert_eq!(
            lookup_timeseries_tag_index(&store, "cpu", "region", &["south".into()]),
            Some(distinct)
        );
    }

    #[test]
    fn ordinary_rows_borrow_and_interned_timeseries_tags_are_hydrated() {
        let store = crate::storage::UnifiedStore::new();
        let row = UnifiedEntity::table_row(
            crate::storage::EntityId::new(1),
            "rows",
            1,
            vec![Value::Array(vec![Value::text("large payload"); 256])],
        );
        let ordinary = hydrate_timeseries_entity_ref(&store, &row);
        assert!(matches!(ordinary, std::borrow::Cow::Borrowed(_)));
        assert!(std::ptr::eq(ordinary.as_ref(), &row));
        let tags = HashMap::from([("host".to_string(), "server-1".to_string())]);
        let mut series = UnifiedEntity::table_row(
            crate::storage::EntityId::new(0),
            TIMESERIES_SERIES_COLLECTION,
            0,
            vec![],
        );
        series.data = EntityData::Row(crate::storage::RowData::with_names(
            vec![
                Value::text("metrics"),
                Value::UnsignedInteger(42),
                encoded_timeseries_tags_value(&tags),
            ],
            vec!["collection".into(), "series_id".into(), "tags".into()],
        ));
        store
            .insert_auto(TIMESERIES_SERIES_COLLECTION, series)
            .expect("series metadata");
        let point = UnifiedEntity::new(
            crate::storage::EntityId::new(2),
            crate::storage::EntityKind::TimeSeriesPoint(Box::new(
                crate::storage::unified::entity::TimeSeriesPointKind {
                    series: "metrics".into(),
                    metric: "cpu".into(),
                },
            )),
            EntityData::TimeSeries(Box::new(crate::storage::unified::entity::TimeSeriesData {
                metric: "cpu".into(),
                series_id: Some(42),
                timestamp_ns: 1,
                value: 7.0,
                tags: HashMap::new(),
                fields: HashMap::new(),
            })),
        );
        let hydrated = hydrate_timeseries_entity_ref(&store, &point);
        assert!(matches!(hydrated, std::borrow::Cow::Owned(_)));
        let EntityData::TimeSeries(data) = &hydrated.data else {
            panic!("point")
        };
        assert_eq!(data.tags, tags);
        assert!(matches!(
            hydrate_timeseries_entity_ref(&store, &hydrated),
            std::borrow::Cow::Borrowed(_)
        ));
        let EntityData::TimeSeries(original) = &point.data else {
            panic!("point")
        };
        assert!(original.tags.is_empty());
    }

    #[test]
    fn cached_tag_lookups_share_the_paged_dictionary_until_it_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tag-lookups.rdb");
        let open = || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
        {
            let db = open();
            db.execute_query("CREATE TIMESERIES latency").unwrap();
            db.execute_query(
                r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES
                ('cpu',1,{"host":"a","tier":1,"ready":true},1796601600000000000),
                ('io',2,{"host":"a","tier":"1","ready":false},1796601601000000000),
                ('cpu',3,{"host":"b"},1796601602000000000),
                ('cpu',4,{},1796601603000000000)"#,
            )
            .unwrap();
            db.checkpoint().unwrap();
        }
        let db = open();
        let store = db.db().store();
        let lookup = |key, text: &str| {
            let values = value_to_tag_index_texts(&Value::text(text)).unwrap();
            lookup_timeseries_tag_index(&store, "latency", key, &values).unwrap()
        };
        let hosts = lookup("host", "a");
        assert_eq!(hosts.len(), 2);
        let (_, reads) = reddb_engine::storage::scan_metrics::capture(|| {
            assert!(lookup("host", "new").is_empty());
            assert!(lookup("unknown", "a").is_empty());
            let tier = lookup("tier", "1");
            assert_eq!(tier.len(), 1);
            assert!(tier.is_subset(&hosts));
            for id in &hosts {
                let tags = kept_series_tags(&store, "latency", *id).unwrap();
                assert_eq!(tags.get("host"), Some(&encoded_json_tag_probe("a")));
            }
        });
        assert_eq!(reads.logical_page_reads, 0);
        let filtered = db
            .execute_query(
                "SELECT metric FROM latency WHERE tags.host IN ('a','b') AND tags.ready = false",
            )
            .unwrap();
        assert_eq!(filtered.result.records.len(), 1);
        assert_eq!(
            filtered.result.records[0].get("metric"),
            Some(&Value::text("io"))
        );
        db.execute_query(
            r#"INSERT INTO latency (metric,value,tags,timestamp)
               VALUES ('net',5,{"host":"new"},1796601604000000000)"#,
        )
        .unwrap();
        assert_eq!(lookup("host", "new").len(), 1);
        let dictionary = store.get_collection(TIMESERIES_SERIES_COLLECTION).unwrap();
        for row in series_catalog_rows(&dictionary, |_| true).unwrap() {
            assert!(dictionary.delete(row.id).unwrap());
        }
        assert!(lookup("host", "a").is_empty());
        assert!(lookup("host", "new").is_empty());
    }

    #[test]
    fn cached_tag_lookups_are_scoped_and_accept_plain_labels() {
        let store = crate::storage::UnifiedStore::new();
        for (collection, host) in [("cpu", "a"), ("io", "b")] {
            let tags = HashMap::from([("host".to_string(), host.to_string())]);
            intern_timeseries_series(&store, collection, "load", &tags).unwrap();
        }
        let values = value_to_tag_index_texts(&Value::text("a")).unwrap();
        let lookup = |name| lookup_timeseries_tag_index(&store, name, "host", &values).unwrap();
        assert_eq!(lookup("cpu"), HashSet::from([0]));
        assert!(lookup("io").is_empty());
        assert_eq!(lookup("cpu"), HashSet::from([0]));
        assert!(value_to_tag_index_texts(&Value::Integer(1)).is_none());
        assert!(value_to_tag_index_texts(&Value::Boolean(true)).is_none());
    }

    #[test]
    fn repeated_points_reuse_paged_series_tags_until_the_dictionary_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("point-tags.rdb");
        let open = || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
        {
            let runtime = open();
            runtime.execute_query("CREATE TIMESERIES latency").unwrap();
            runtime
                .execute_query(
                    r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES
                       ('cpu',1,{"host":"a"},1796601600000000000),
                       ('cpu',2,{"host":"a"},1796601601000000000)"#,
                )
                .unwrap();
            runtime.checkpoint().unwrap();
        }
        let runtime = open();
        let store = runtime.db().store();
        let dictionary = store.get_collection(TIMESERIES_SERIES_COLLECTION).unwrap();
        let points =
            series_catalog_rows(&store.get_collection("latency").unwrap(), |_| true).unwrap();
        assert_eq!(points.len(), 2);
        let read = |point| {
            let hydrated = hydrate_timeseries_entity_ref(&store, point);
            let EntityData::TimeSeries(data) = &hydrated.data else {
                panic!("point")
            };
            data.tags.clone()
        };
        let first = read(&points[0]);
        assert_eq!(first.get("host"), Some(&encoded_json_tag_probe("a")));
        let (next, metrics) = reddb_engine::storage::scan_metrics::capture(|| read(&points[1]));
        assert_eq!(next, first);
        assert_eq!(metrics.logical_page_reads, 0);

        let entries = series_catalog_rows(&dictionary, |_| true).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(dictionary.delete(entries[0].id).unwrap());
        assert!(read(&points[0]).is_empty());
    }

    #[test]
    fn live_series_cache_hits_and_auto_invalidates_on_stamp_change() {
        let store = crate::storage::UnifiedStore::new();
        let tags_a = HashMap::from([("host".to_string(), "srv1".to_string())]);
        let tags_b = HashMap::from([("host".to_string(), "srv2".to_string())]);

        let id_a = intern_timeseries_series(&store, "cpu", "usage", &tags_a).unwrap();
        assert_eq!(id_a, 0);
        // Second call must hit the live cache and return the same ID.
        assert_eq!(
            intern_timeseries_series(&store, "cpu", "usage", &tags_a).unwrap(),
            0
        );
        assert!(store.timeseries_series_cache.read().is_some());

        // External write bypassing `intern_timeseries_series` (e.g. batch replay)
        // must move `ConfigStamp` and force cache rebuild automatically.
        let mut batch = TimeseriesBatchInterner::default();
        let id_b = batch.intern(&store, "cpu", "usage", &tags_b).unwrap();
        assert_eq!(id_b, 1);
        assert_eq!(
            intern_timeseries_series(&store, "cpu", "usage", &tags_b).unwrap(),
            1
        );

        // Removing the dictionary invalidates the cache so IDs start fresh at 0.
        remove_timeseries_series_dictionary(&store, "cpu");
        assert!(store.timeseries_series_cache.read().is_none());
        let id_after_drop = intern_timeseries_series(&store, "cpu", "usage", &tags_b).unwrap();
        assert_eq!(id_after_drop, 0);
    }

    #[test]
    fn multi_row_insert_reuses_interleaved_tags_and_distinguishes_metrics_and_types() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        runtime
            .execute_query("CREATE TIMESERIES latency")
            .expect("create series");
        let before = INSERT_SERIES_HITS.with(std::cell::Cell::get);
        let result = runtime
            .execute_query(
                r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES
                   ('cpu',1,{"host":"a","rack":1},1000),
                   ('cpu',2,{"host":"a","rack":"1"},2000),
                   ('cpu',3,{"host":"a","rack":1},3000),
                   ('io',4,{"host":"a","rack":1},4000),
                   ('cpu',5,{"host":"a","rack":"1"},5000),
                   ('cpu',6,{"host":"a","rack":1},6000)"#,
            )
            .expect("insert interleaved points");
        assert_eq!(result.affected_rows, 6);
        assert_eq!(INSERT_SERIES_HITS.with(std::cell::Cell::get) - before, 2);
        assert_eq!(posted_ids(&runtime), [0, 1, 2]);
        let manager = runtime
            .db()
            .store()
            .get_collection("latency")
            .expect("point collection");
        let mut points = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                if let EntityData::TimeSeries(point) = &entity.data {
                    points.push((
                        point.timestamp_ns,
                        point.series_id.expect("interned series"),
                    ));
                }
                true
            })
            .expect("read points");
        points.sort_unstable();
        assert_eq!(
            points,
            [
                (1000, 0),
                (2000, 1),
                (3000, 0),
                (4000, 2),
                (5000, 1),
                (6000, 0)
            ]
        );
    }

    #[test]
    fn insert_batch_rechecks_ids_after_dictionary_rebuild() {
        let store = crate::storage::UnifiedStore::new();
        let mut batch = TimeseriesInsertBatch::default();
        let prepared = batch
            .prepare(vec![("tags".into(), Value::text(r#"{"host":"a"}"#))])
            .expect("valid tags")
            .expect("cacheable tags");
        let mut intern = || {
            intern_timeseries_insert(
                &store,
                "cpu",
                "load",
                &prepared.tags,
                Some(&mut prepared.key),
            )
            .expect("intern series")
        };
        assert_eq!(intern(), 0);
        remove_timeseries_series_dictionary(&store, "cpu");
        remove_timeseries_tag_index(&store, "cpu");
        assert_eq!(
            intern_timeseries_series(&store, "cpu", "load", &HashMap::new())
                .expect("replace series"),
            0
        );
        assert_eq!(intern(), 1);
    }

    #[test]
    fn invalid_tags_after_batch_hit_leave_no_points() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        runtime
            .execute_query("CREATE TIMESERIES latency")
            .expect("create series");
        let error = runtime
            .execute_query(
                r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES
                   ('cpu',1,'{"host":"a"}',1000),
                   ('cpu',2,'{"host":"a"}',2000),
                   ('cpu',3,'bad',3000)"#,
            )
            .expect_err("invalid tags must fail the batch");
        assert!(
            error
                .to_string()
                .contains("timeseries tags must be valid JSON"),
            "{error}"
        );
        let rows = runtime
            .execute_query("SELECT value FROM latency")
            .expect("read points");
        assert!(rows.result.records.is_empty());
    }

    #[test]
    fn multi_row_timeseries_insert_batches_wal_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ts-batch.rdb");
        {
            let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            rt.execute_query("CREATE TIMESERIES metrics RETENTION 7 d")
                .unwrap();
            let values = (0..50)
                .map(|i| {
                    format!(
                        "('cpu.usage', {:.1}, {{host: 'srv{}'}}, {})",
                        10.0 + i as f64,
                        i % 10,
                        1_700_000_000_000_000_000u64 + i as u64 * 1_000_000
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO metrics (metric, value, tags, timestamp) VALUES {values}"
            ))
            .unwrap();
            let count = rt
                .execute_query("SELECT COUNT(*) AS n FROM metrics")
                .unwrap();
            assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(50)));
        }
        let reopened = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
        let count = reopened
            .execute_query("SELECT COUNT(*) AS n FROM metrics")
            .unwrap();
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(50)));
        let filtered = reopened
            .execute_query("SELECT value FROM metrics WHERE tags.host = 'srv3'")
            .unwrap();
        assert_eq!(filtered.result.records.len(), 5);
    }

    #[test]
    fn sealed_hypertable_one_bit_clock_count_parity_rollback_eviction_and_reopen() {
        use crate::storage::memory_pools::MemoryPool;
        use crate::storage::timeseries::chunk::{
            ts_clock_count_override_lock, ts_clock_count_stats_snapshot, ScopedTsClockCountOverride,
        };

        let _override_guard = ts_clock_count_override_lock();
        let dir = tempfile::tempdir().expect("ts clock dir");
        let path = dir.path().join("ts-clock-sql.rdb");
        let opts = crate::RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        const CHUNK_NS: u64 = 1_000_000_000; // 1s chunks
        const PERIOD_NS: u64 = 1_000_000; // 1ms ticks
        const BASE_NS: u64 = 1_700_000_000 * CHUNK_NS;

        let mut all_points: Vec<(u64, f64)> = Vec::new();
        let mut seed = 0x5EED_C10Cu64;
        let mut next_jitter = || -> i64 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % 41) as i64 - 20 // ±20 ns jitter around 1ms period
        };

        // 2 chunks × 200 jittered points = 400 rows (triggers multi-block morsel path too).
        // Start each chunk 10 periods after the chunk boundary so ±20 ns jitter stays
        // strictly inside `[chunk_base, chunk_base + CHUNK_NS)`.
        for chunk_idx in 0..2u64 {
            let chunk_base = BASE_NS + chunk_idx * CHUNK_NS + 10 * PERIOD_NS;
            for i in 0..200u64 {
                let ts = (chunk_base + i * PERIOD_NS).wrapping_add_signed(next_jitter());
                let val = ((chunk_idx * 200 + i) % 17) as f64 * 0.5;
                all_points.push((ts, val));
            }
        }
        all_points.sort_by_key(|(ts, _)| *ts);

        let oracle_count = |lo: u64, hi: u64| -> i64 {
            if lo > hi {
                return 0;
            }
            all_points
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts <= hi)
                .count() as i64
        };
        let oracle_sum = |lo: u64, hi: u64| -> f64 {
            all_points
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts <= hi)
                .map(|&(_, v)| v)
                .sum()
        };

        {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("open runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query("CREATE HYPERTABLE sensor_clock TIME_COLUMN ts CHUNK_INTERVAL '1s'")
                .expect("create columnar hypertable");

            for batch in all_points.chunks(50) {
                let tuples = batch
                    .iter()
                    .map(|(ts, val)| format!("({ts}, {val})"))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO sensor_clock (ts, value) VALUES {tuples}"
                ))
                .expect("insert points");
            }

            let sealed = rt.seal_hypertable_chunks("sensor_clock").expect("seal");
            assert_eq!(sealed, 2);
            assert!(
                rt.db()
                    .hypertables()
                    .sql_projection("sensor_clock")
                    .is_some(),
                "expected active SqlProjection after sealing all chunks"
            );

            // Derived clock proofs must be resident and charged into IndexMemory.
            let proof_bytes = rt.db().hypertables().clock_proof_bytes_in_use();
            assert!(
                proof_bytes > 0,
                "expected nonzero derived clock proof bytes after sealing jittered chunks"
            );
            rt.refresh_memory_accounting();
            assert!(
                rt.memory_accounting().used_bytes(MemoryPool::IndexMemory) >= proof_bytes,
                "clock proof side data must be charged into MemoryPool::IndexMemory"
            );

            let before = ts_clock_count_stats_snapshot();

            // Tick-aligned, cross-chunk, reversed, and SUM queries must match oracle 100%.
            let windows = [
                (BASE_NS + 10 * PERIOD_NS, BASE_NS + 90 * PERIOD_NS - 1),
                (
                    BASE_NS + 50 * PERIOD_NS,
                    BASE_NS + CHUNK_NS + 120 * PERIOD_NS - 1,
                ),
                (BASE_NS + 100 * PERIOD_NS, BASE_NS + 20 * PERIOD_NS), // reversed
            ];
            for (lo, hi) in windows {
                let res = rt
                    .execute_query(&format!(
                        "SELECT COUNT(*) AS n FROM sensor_clock WHERE ts >= {lo} AND ts <= {hi}"
                    ))
                    .expect("clock COUNT(*)");
                assert_eq!(
                    res.result.records[0].get("n"),
                    Some(&Value::Integer(oracle_count(lo, hi))),
                    "COUNT(*) mismatch for [{lo}, {hi}]"
                );
            }

            let after_clock = ts_clock_count_stats_snapshot();
            assert!(
                after_clock.resolved_total > before.resolved_total,
                "expected One-Bit Clock proof to resolve SQL COUNT(*) without LZ4 decode: before={before:?} after={after_clock:?}"
            );

            // SUM(value) stays strictly on stock exact path (unchanged order/semantics).
            let (sum_lo, sum_hi) = (BASE_NS + 10 * PERIOD_NS, BASE_NS + 90 * PERIOD_NS - 1);
            let sum_res = rt
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n, SUM(value) AS s FROM sensor_clock WHERE ts >= {sum_lo} AND ts <= {sum_hi}"
                ))
                .expect("SUM query");
            assert_eq!(
                sum_res.result.records[0].get("n"),
                Some(&Value::Integer(oracle_count(sum_lo, sum_hi)))
            );
            let actual_sum = match sum_res.result.records[0].get("s") {
                Some(Value::Float(f)) => *f,
                Some(Value::Integer(i)) => *i as f64,
                other => panic!("unexpected SUM value: {other:?}"),
            };
            assert!(
                (actual_sum - oracle_sum(sum_lo, sum_hi)).abs() < 1e-9,
                "SUM mismatch: actual={actual_sum} expected={}",
                oracle_sum(sum_lo, sum_hi)
            );

            // Rollback switch (`REDDB_DISABLE_TS_CLOCK_COUNT=1` equivalent) bypasses clock path cleanly.
            {
                let _disabled = ScopedTsClockCountOverride::force(false);
                let snap_pre = ts_clock_count_stats_snapshot();
                assert!(!snap_pre.enabled);
                let res = rt
                    .execute_query(&format!(
                        "SELECT COUNT(*) AS n FROM sensor_clock WHERE ts >= {} AND ts <= {}",
                        BASE_NS + 10 * PERIOD_NS,
                        BASE_NS + 90 * PERIOD_NS - 1
                    ))
                    .expect("disabled rollback COUNT(*)");
                assert_eq!(
                    res.result.records[0].get("n"),
                    Some(&Value::Integer(oracle_count(
                        BASE_NS + 10 * PERIOD_NS,
                        BASE_NS + 90 * PERIOD_NS - 1
                    )))
                );
                let snap_post = ts_clock_count_stats_snapshot();
                assert_eq!(
                    snap_post.resolved_total, snap_pre.resolved_total,
                    "rollback switch must bypass One-Bit Clock resolution"
                );
            }

            // Independent pressure eviction drops derived proofs without breaking SqlProjection.
            let evict_before = ts_clock_count_stats_snapshot();
            let freed = rt.db().hypertables().evict_clock_proofs();
            assert_eq!(freed as u64, proof_bytes);
            assert_eq!(rt.db().hypertables().clock_proof_bytes_in_use(), 0);
            let evict_after = ts_clock_count_stats_snapshot();
            assert!(evict_after.proofs_evicted_total >= evict_before.proofs_evicted_total + 2);
            assert!(
                rt.db()
                    .hypertables()
                    .sql_projection("sensor_clock")
                    .is_some(),
                "evicting derived clock proofs must keep SqlProjection intact"
            );

            // Query still succeeds via stock LZ4 fallback after eviction.
            let res_after_evict = rt
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM sensor_clock WHERE ts >= {} AND ts <= {}",
                    BASE_NS + 10 * PERIOD_NS,
                    BASE_NS + 90 * PERIOD_NS - 1
                ))
                .expect("COUNT(*) after proof eviction");
            assert_eq!(
                res_after_evict.result.records[0].get("n"),
                Some(&Value::Integer(oracle_count(
                    BASE_NS + 10 * PERIOD_NS,
                    BASE_NS + 90 * PERIOD_NS - 1
                )))
            );

            rt.checkpoint().expect("checkpoint sealed hypertable");
        }

        // Cold reopen: verify exact counts survive restart and clock proof re-engages cleanly.
        {
            let reopened = RedDBRuntime::with_options(opts).expect("reopen sealed hypertable");
            reopened
                .execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            let lo = BASE_NS + 25 * PERIOD_NS;
            let hi = BASE_NS + CHUNK_NS + 75 * PERIOD_NS - 1;
            let expected = oracle_count(lo, hi);

            let q1 = reopened
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM sensor_clock WHERE ts >= {lo} AND ts <= {hi}"
                ))
                .expect("cold reopen query 1");
            assert_eq!(
                q1.result.records[0].get("n"),
                Some(&Value::Integer(expected))
            );

            let before_q2 = ts_clock_count_stats_snapshot();
            let q2 = reopened
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM sensor_clock WHERE ts >= {lo} AND ts <= {hi}"
                ))
                .expect("warm reopened query 2");
            assert_eq!(
                q2.result.records[0].get("n"),
                Some(&Value::Integer(expected))
            );
            let after_q2 = ts_clock_count_stats_snapshot();
            assert!(
                after_q2.resolved_total > before_q2.resolved_total,
                "expected reopened sealed blocks to resolve COUNT(*) via One-Bit Clock proof on warm query: before={before_q2:?} after={after_q2:?}"
            );
        }
    }

    #[test]
    fn b51_checkpoint_tail_chunk_multi_device_clock_proof_group_by_and_top_k_survive_reopen() {
        std::thread::Builder::new()
            .name("b51-hypertable-e2e".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(b51_checkpoint_tail_chunk_multi_device_clock_proof_group_by_and_top_k_body)
            .expect("spawn b51 test thread")
            .join()
            .expect("b51 test thread panicked");
    }

    fn b51_checkpoint_tail_chunk_multi_device_clock_proof_group_by_and_top_k_body() {
        use crate::storage::timeseries::chunk::ts_clock_count_stats_snapshot;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b51-hypertable.rdb");
        let opts = crate::RedDBOptions::persistent(&path)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        const CHUNKS: u64 = 10;
        const CHUNK_NS: u64 = 10_000_000_000; // 10s
        const TICKS_PER_CHUNK: u64 = 100; // 100ms ticks
        const PERIOD_NS: u64 = CHUNK_NS / TICKS_PER_CHUNK;
        const DEVICES: u64 = 10;
        const BASE_NS: u64 = 1_700_000_000_000_000_000;

        let mut all_rows: Vec<(u64, String, f64)> =
            Vec::with_capacity((CHUNKS * TICKS_PER_CHUNK * DEVICES) as usize);
        for chunk_idx in 0..CHUNKS {
            for tick in 0..TICKS_PER_CHUNK {
                let ts = BASE_NS + chunk_idx * CHUNK_NS + tick * PERIOD_NS;
                for dev in 0..DEVICES {
                    let dev_name = format!("dev_{dev:02}");
                    let val = ((chunk_idx * 100 + tick + dev * 7) % 1000) as f64 * 0.5;
                    all_rows.push((ts, dev_name, val));
                }
            }
        }

        let sealed_lo = BASE_NS + CHUNK_NS;
        let sealed_hi = BASE_NS + 8 * CHUNK_NS - 1;
        let sealed_expected = all_rows
            .iter()
            .filter(|(ts, _, _)| *ts >= sealed_lo && *ts <= sealed_hi)
            .count() as i64;
        assert_eq!(sealed_expected, 7_000);

        let tail_lo = BASE_NS + 5 * CHUNK_NS;
        let tail_hi = BASE_NS + 9 * CHUNK_NS + 50 * PERIOD_NS;
        let tail_expected = all_rows
            .iter()
            .filter(|(ts, _, _)| *ts >= tail_lo && *ts <= tail_hi)
            .count() as i64;
        assert_eq!(tail_expected, 4_510);

        let check_queries = |rt: &RedDBRuntime,
                             expect_zero_row_scan: bool,
                             expected_sealed: i64| {
            let (res_sealed, m_sealed) = reddb_engine::storage::scan_metrics::capture(|| {
                rt.execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM bench_ts WHERE ts >= {sealed_lo} AND ts <= {sealed_hi}"
                ))
                .expect("sealed range count")
            });
            assert_eq!(
                res_sealed.result.records[0].get("n"),
                Some(&Value::Integer(expected_sealed))
            );
            let scan = m_sealed.count_scan.expect("observed count scan");
            assert_eq!(scan.matched, expected_sealed as u64);
            if expect_zero_row_scan {
                assert_eq!(
                    scan.resident + scan.decoded,
                    0,
                    "sealed-prefix COUNT(*) must visit zero row entities, visited resident={} decoded={}",
                    scan.resident,
                    scan.decoded
                );
            }

            // Range overlapping the open tail chunk must fall back cleanly to exact row count.
            let res_tail = rt
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM bench_ts WHERE ts >= {tail_lo} AND ts <= {tail_hi}"
                ))
                .expect("tail-overlapping count");
            let expected_tail = if expected_sealed == sealed_expected {
                tail_expected
            } else {
                tail_expected + (expected_sealed - sealed_expected)
            };
            assert_eq!(
                res_tail.result.records[0].get("n"),
                Some(&Value::Integer(expected_tail))
            );

            // GROUP BY device_id over sealed range (untyped hypertable: declared_schema == false).
            let res_group = rt
                .execute_query(&format!(
                    "SELECT device_id, COUNT(*) AS cnt, AVG(val) AS avg_v FROM bench_ts WHERE ts >= {sealed_lo} AND ts <= {sealed_hi} GROUP BY device_id ORDER BY device_id"
                ))
                .expect("group by device_id");
            assert_eq!(res_group.result.records.len(), DEVICES as usize);
            if expected_sealed == sealed_expected {
                for dev in 0..DEVICES {
                    let dev_name = format!("dev_{dev:02}");
                    let rec = &res_group.result.records[dev as usize];
                    assert_eq!(rec.get("device_id"), Some(&Value::text(dev_name.clone())));
                    assert_eq!(rec.get("cnt"), Some(&Value::Integer(700)));
                    let expected_avg: f64 = all_rows
                        .iter()
                        .filter(|(ts, d, _)| *ts >= sealed_lo && *ts <= sealed_hi && d == &dev_name)
                        .map(|(_, _, v)| *v)
                        .sum::<f64>()
                        / 700.0;
                    let actual_avg = match rec.get("avg_v") {
                        Some(Value::Float(f)) => *f,
                        Some(Value::Integer(i)) => *i as f64,
                        other => panic!("unexpected avg_v: {other:?}"),
                    };
                    assert!(
                        (actual_avg - expected_avg).abs() < 1e-9,
                        "avg mismatch for {dev_name}: actual={actual_avg} expected={expected_avg}"
                    );
                }
            }

            // Streaming Top-K DESC / ASC / OFFSET over all 10,000 rows.
            let max_ts = BASE_NS + (CHUNKS - 1) * CHUNK_NS + (TICKS_PER_CHUNK - 1) * PERIOD_NS;
            let res_desc = rt
                .execute_query("SELECT ts, device_id, val FROM bench_ts ORDER BY ts DESC LIMIT 10")
                .expect("ORDER BY ts DESC LIMIT 10");
            assert_eq!(res_desc.result.records.len(), 10);
            for rec in &res_desc.result.records {
                assert_eq!(rec.get("ts"), Some(&Value::Integer(max_ts as i64)));
            }

            let res_desc_off = rt
                .execute_query(
                    "SELECT ts, device_id FROM bench_ts ORDER BY ts DESC LIMIT 5 OFFSET 10",
                )
                .expect("ORDER BY ts DESC LIMIT 5 OFFSET 10");
            assert_eq!(res_desc_off.result.records.len(), 5);
            for rec in &res_desc_off.result.records {
                assert_eq!(
                    rec.get("ts"),
                    Some(&Value::Integer((max_ts - PERIOD_NS) as i64))
                );
            }

            let res_asc = rt
                .execute_query("SELECT ts, device_id FROM bench_ts ORDER BY ts ASC LIMIT 10")
                .expect("ORDER BY ts ASC LIMIT 10");
            assert_eq!(res_asc.result.records.len(), 10);
            for rec in &res_asc.result.records {
                assert_eq!(rec.get("ts"), Some(&Value::Integer(BASE_NS as i64)));
            }
        };

        // Phase 1: ingest + ordinary checkpoint() (NO manual seal_hypertable_chunks).
        {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("open phase 1");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query("CREATE HYPERTABLE bench_ts TIME_COLUMN ts CHUNK_INTERVAL '10s'")
                .expect("create hypertable");
            for batch in all_rows.chunks(50) {
                let tuples = batch
                    .iter()
                    .map(|(ts, dev, val)| format!("({ts}, '{dev}', {val})"))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO bench_ts (ts, device_id, val) VALUES {tuples}"
                ))
                .expect("insert batch");
            }

            let before_ckpt = ts_clock_count_stats_snapshot();
            rt.checkpoint().expect("checkpoint seals 9 non-tail chunks");
            let after_ckpt = ts_clock_count_stats_snapshot();

            // 9 older chunks sealed columnar, 10th tail chunk left open.
            assert_eq!(rt.columnar_chunk_count("bench_ts"), 9);
            assert!(
                after_ckpt.proofs_built_total >= before_ckpt.proofs_built_total + 9,
                "expected 9 multi-device clock proofs built during checkpoint seal: before={before_ckpt:?} after={after_ckpt:?}"
            );
            let proj = rt
                .db()
                .hypertables()
                .sql_projection("bench_ts")
                .expect("sealed-prefix SqlProjection must publish despite open tail chunk");
            assert_eq!(proj.blocks.len(), 9);
            assert_eq!(
                proj.unsealed_windows,
                vec![(BASE_NS + 9 * CHUNK_NS, BASE_NS + 10 * CHUNK_NS)]
            );

            let before_q = ts_clock_count_stats_snapshot();
            check_queries(&rt, true, sealed_expected);
            let after_q = ts_clock_count_stats_snapshot();
            assert!(
                after_q.resolved_total > before_q.resolved_total,
                "expected multi-device clock proofs to resolve COUNT(*) on live checkpointed runtime: before={before_q:?} after={after_q:?}"
            );
        }

        // Phase 2: cold reopen must hit persisted ProjectionSeal with 0 row scans,
        // lazily learn multi-device ClockScheduleProofs on query #1, and resolve in O(1) on query #2.
        {
            let (rt, boot_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
                RedDBRuntime::with_options(opts.clone()).expect("cold reopen phase 2")
            });
            assert_eq!(
                boot_metrics.projection_rows_checked, 0,
                "cold reopen must certify sealed-prefix ProjectionSeal without rescanning primary rows"
            );
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            assert!(
                rt.db().hypertables().sql_projection("bench_ts").is_some(),
                "sealed-prefix SqlProjection must survive cold reopen"
            );

            let before_cold = ts_clock_count_stats_snapshot();
            check_queries(&rt, true, sealed_expected);
            let after_cold = ts_clock_count_stats_snapshot();
            assert!(
                after_cold.proofs_built_total > before_cold.proofs_built_total,
                "cold reopen query #1 must lazily learn multi-device clock proofs: before={before_cold:?} after={after_cold:?}"
            );

            let before_warm = ts_clock_count_stats_snapshot();
            check_queries(&rt, true, sealed_expected);
            let after_warm = ts_clock_count_stats_snapshot();
            assert!(
                after_warm.resolved_total > before_warm.resolved_total,
                "cold reopen query #2 must resolve COUNT(*) via multi-device clock proof: before={before_warm:?} after={after_warm:?}"
            );

            // Late write into sealed chunk 2 invalidates projection immediately and across reopen.
            let late_ts = BASE_NS + 2 * CHUNK_NS + 5 * PERIOD_NS;
            rt.execute_query(&format!(
                "INSERT INTO bench_ts (ts, device_id, val) VALUES ({late_ts}, 'dev_00', 42.0)"
            ))
            .expect("late insert into sealed chunk");
            let res_late = rt
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM bench_ts WHERE ts >= {sealed_lo} AND ts <= {sealed_hi}"
                ))
                .expect("count after late insert");
            assert_eq!(
                res_late.result.records[0].get("n"),
                Some(&Value::Integer(sealed_expected + 1))
            );
            rt.checkpoint().expect("checkpoint with stale sealed chunk");
        }

        // Phase 3: reopen after late write into sealed chunk must reject stale block and return exact count.
        {
            let rt = RedDBRuntime::with_options(opts).expect("reopen phase 3");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            let res_reopen = rt
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM bench_ts WHERE ts >= {sealed_lo} AND ts <= {sealed_hi}"
                ))
                .expect("count after reopen with late write");
            assert_eq!(
                res_reopen.result.records[0].get("n"),
                Some(&Value::Integer(sealed_expected + 1))
            );
        }
    }

    #[test]
    fn saved_window_counts_only_decode_edges_and_recheck_writes() {
        use crate::storage::unified::ts_block_summary::TS_BLOCK_ROWS;

        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("windows.rdb"))
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0)
            .with_checkpoint_columnar_emission_budget_chunks(1);
        let open = || {
            let mut rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            rt.stop_background_tasks_for_test();
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .unwrap();
            rt
        };
        let base = 1_700_000_000_000_000_000i64;
        let time = |i: i64| base + i * 1_000_000;
        {
            let rt = open();
            rt.execute_query("CREATE HYPERTABLE meters TIME_COLUMN ts CHUNK_INTERVAL '1s'")
                .unwrap();
            for start in (0..2500).step_by(100) {
                let values = (start..start + 100)
                    .map(|i| format!("({}, {})", time(i), i % 2))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!("INSERT INTO meters (ts, meter) VALUES {values}"))
                    .unwrap();
            }
            rt.checkpoint().unwrap();
        }
        let rt = open();
        let check = |predicate: &str, expected: i64| {
            let sql = format!("SELECT COUNT(*) AS n FROM meters WHERE {predicate}");
            let (result, metrics) =
                reddb_engine::storage::scan_metrics::capture(|| rt.execute_query(&sql).unwrap());
            assert_eq!(
                result.result.records[0].get("n"),
                Some(&Value::Integer(expected)),
                "{sql}"
            );
            metrics.count_scan.unwrap_or_default()
        };
        let window = format!("ts > {} AND ts < {}", time(100), time(2400));
        check(&format!("ts >= {base} AND ts <= {}", time(2499)), 2500);
        check(&window, 2299);
        let edges = format!("ts >= {} AND ts <= {}", time(100) + 1, time(2400) - 1);
        let scan = check(&edges, 2299);
        assert!(
            scan.decoded > 0 && scan.decoded <= 2 * TS_BLOCK_ROWS as u64,
            "decoded {} rows",
            scan.decoded
        );
        check(&format!("{window} AND meter = 0"), 1149);
        check(&format!("{window} AND ts != {}", time(500)), 2298);
        check(&format!("ts < {} OR ts >= {}", time(10), time(2490)), 20);

        let late = format!("INSERT INTO meters (ts, meter) VALUES ({}, 0)", time(501));
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query(&late).unwrap();
        check(&window, 2300);
        rt.execute_query("ROLLBACK").unwrap();
        check(&window, 2299);
        rt.execute_query(&late).unwrap();
        check(&window, 2300);
        rt.execute_query("ALTER TABLE meters SET APPEND_ONLY = false")
            .unwrap();
        rt.execute_query(&format!(
            "UPDATE meters SET ts = {} WHERE ts = {}",
            time(50),
            time(600)
        ))
        .unwrap();
        rt.execute_query(&format!("DELETE FROM meters WHERE ts = {}", time(700)))
            .unwrap();
        check(&window, 2298);
        rt.checkpoint().unwrap();
        drop(rt);
        let reopened = open();
        let sql = format!("SELECT COUNT(*) AS n FROM meters WHERE {window}");
        assert_eq!(
            reopened.execute_query(&sql).unwrap().result.records[0].get("n"),
            Some(&Value::Integer(2298))
        );
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn first_filtered_window_after_revalidation_skips_old_blocks_without_a_second_scan() {
        use hypertable_block_cache::telemetry_snapshot;
        use reddb_engine::storage::scan_metrics::capture;

        if crate::ran_with_test_env(&[]) {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("first-window.rdb"))
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            rt.execute_query("CREATE HYPERTABLE samples TIME_COLUMN ts CHUNK_INTERVAL '1h'")
                .unwrap();
            for start in (0..2048).step_by(256) {
                let values = (start..start + 256)
                    .map(|i| format!("({}, {}, {i})", i / 2, i % 2))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO samples (ts, park, value) VALUES {values}"
                ))
                .unwrap();
            }
            rt.seal_hypertable_chunks("samples").unwrap();
            rt.checkpoint().unwrap();
            let db = rt.db();
            let mut seal = db.hypertables().projection_seal("samples").unwrap();
            seal.digest[0] ^= 1;
            db.hypertables().remember_projection_seal("samples", seal);
            db.persist_metadata().unwrap();
        }

        let (rt, boot) = capture(|| RedDBRuntime::with_options(opts).unwrap());
        assert_eq!(boot.projection_rows_checked, 2048);
        let before = telemetry_snapshot();
        let result = rt
            .execute_query(
                "SELECT * FROM samples WHERE ts >= 1004 AND park = 1 AND ts < 1024 ORDER BY ts DESC LIMIT 64",
            )
            .unwrap()
            .result;
        let after = telemetry_snapshot();
        let ids = result
            .records
            .iter()
            .map(|row| field_as_u64(row.get("value").unwrap()).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            ids,
            (1004u64..1024)
                .rev()
                .map(|ts| ts * 2 + 1)
                .collect::<Vec<_>>()
        );
        assert_eq!(after.projection_rebuilds, before.projection_rebuilds);
        assert!(after.projection_hits > before.projection_hits);
        assert!(after.topk_blocks_skipped > before.topk_blocks_skipped);
    }

    /// B-601: a checkpoint read the whole table again for each finished block.
    #[test]
    fn a_checkpoint_reads_the_rows_once_for_all_finished_blocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let opts = RedDBOptions::persistent(dir.path().join("blocks.rdb"));
        let rt = RedDBRuntime::with_options(opts).expect("open");
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '10s'",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let reads = || TIME_BLOCK_READS.with(std::cell::Cell::get);
        for (from, to, finished) in [(0u64, 120u64, 11usize), (120, 150, 14)] {
            let rows = (from..to).map(|i| format!("({}, {i})", i * 1_000_000_000));
            let rows = rows.collect::<Vec<_>>().join(",");
            rt.execute_query(&format!("INSERT INTO cpu (ts, value) VALUES {rows}"))
                .expect("insert");
            let before = reads();
            rt.checkpoint().expect("checkpoint");
            assert_eq!(reads() - before, 1);
            assert_eq!(rt.columnar_chunk_count("cpu"), finished);
            // Published only after every block matched the rows byte by byte.
            let projection = rt.db().hypertables().sql_projection("cpu");
            assert_eq!(projection.expect("projection").blocks.len(), finished);
            rt.checkpoint().expect("checkpoint without a change");
            assert_eq!(reads() - before, 1);
        }
    }

    #[test]
    fn time_blocks_are_complete_with_a_full_buffer_and_a_wrong_counter() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '10s'")
            .expect("create");
        // Six blocks of eight rows, one row of each block at a time.
        for i in 0..8u64 {
            for block in 0..6u64 {
                let ts = (block * 10 + 7 - i) * 1_000_000_000;
                rt.execute_query(&format!("INSERT INTO cpu (ts, value) VALUES ({ts}, {i})"))
                    .expect("insert");
            }
        }
        let db = rt.db();
        let manager = db.store().get_collection("cpu").expect("rows");
        let expected: Vec<Vec<(u64, f64)>> = (0..6u64)
            .map(|block| {
                (0..8u64)
                    .map(|k| ((block * 10 + k) * 1_000_000_000, (7 - k) as f64))
                    .collect()
            })
            .collect();
        // Rows in memory come in any order, so with a small buffer the number
        // of reads differs. Every read builds at least one of the six blocks.
        for (buffer_points, wrong_counter, expected_reads) in [
            (48, false, 1..=1),
            (48, true, 2..=2),
            (20, false, 1..=6),
            (1, true, 2..=6),
        ] {
            let mut metas = db.hypertables().show_chunks("cpu");
            assert_eq!(metas.len(), 6);
            if wrong_counter {
                metas[2].row_count = 3;
                metas[4].row_count = 100;
            }
            let (blocks, reads) = build_time_blocks(
                &manager,
                "ts",
                &metas,
                buffer_points,
                |_| {},
                |_, points| Ok(points),
            )
            .expect("build");
            assert_eq!(blocks, expected);
            assert!(
                expected_reads.contains(&reads),
                "{buffer_points} {wrong_counter}: {reads}"
            );
        }
    }

    #[test]
    fn low_memory_reopen_learns_only_time_bounds_without_sealing_unverified_data() {
        use hypertable_block_cache::lookup_cached_fence;
        use reddb_engine::storage::scan_metrics::capture;

        let dir = tempfile::tempdir().expect("tempdir");
        let opts = RedDBOptions::persistent(dir.path().join("bounded-window.rdb"))
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let name = "bounded_history";
        // Keep the backing address unique for the process-wide fence cache
        // without retaining the reader and its file lock across reopen.
        let _original = {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("create database");
            rt.execute_query(
                "CREATE HYPERTABLE bounded_history TIME_COLUMN ts CHUNK_INTERVAL '1h'",
            )
            .expect("create hypertable");
            for start in (0..4096).step_by(256) {
                let values = (start..start + 256)
                    .map(|id| {
                        let ts = if id == 1 { 2046 } else { id / 2 };
                        format!("({ts}, {}, {id})", id % 2)
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO bounded_history (ts, park, value) VALUES {values}"
                ))
                .expect("insert history");
            }
            rt.seal_hypertable_chunks(name).expect("seal");
            rt.checkpoint().expect("checkpoint");
            rt.db()
                .store()
                .get_collection(name)
                .expect("table")
                .backing_source()
                .as_ref()
                .map(Arc::downgrade)
        };
        let rt = RedDBRuntime::with_options(opts.with_memory_budget(768 << 20)).expect("reopen");
        let db = rt.db();
        let registry = db.hypertables();
        let manager = db.store().get_collection(name).expect("table");
        let spec = registry.get(name).expect("spec");
        let contract = db.collection_contract_arc(name).expect("contract");
        let chunks = registry.show_chunks(name);
        let mut stale = registry.projection_seal(name).expect("saved seal");
        stale.digest[0] ^= 1;
        registry.remember_projection_seal(name, stale);
        let cached = || {
            manager
                .try_with_pinned_backing(|view| Ok(lookup_cached_fence(name, "ts", view)))
                .expect("inspect backing")
                .expect("paged table")
        };
        assert!(cached().is_none());
        rt.refresh_memory_accounting();
        let free =
            rt.memory_budget().resolved_bytes - rt.memory_accounting().admission_committed_bytes();
        let pressure = rt
            .try_reserve_query_buffer((free - 128 * 1024) as usize)
            .expect("leave room for bounds");
        assert!(rt.try_reserve_query_buffer(manager.count() * 128).is_none());
        let verify =
            |phase| verified_projection(&rt, registry, &spec, &chunks, &manager, &contract, phase);
        assert!(verify(ProjectionRefresh::Checkpoint).is_none());
        assert!(cached().is_none());
        let (projection, scan) = capture(|| verify(ProjectionRefresh::Reopen));
        assert!(projection.is_none());
        assert_eq!(scan.projection_rows_checked, 0);
        assert_eq!(registry.projection_seal(name), Some(stale));
        let fence = cached().expect("bounds learned before the first query");
        assert_eq!(fence.total_rows, 4096);
        assert_eq!(fence.blocks.len(), 16);
        assert_eq!(fence.blocks[0].max_ts, 2046);
        drop(pressure);
        let rows = rt.execute_query(
            "SELECT * FROM bounded_history WHERE ts >= 2045 AND park = 1 AND ts < 2047 ORDER BY ts DESC LIMIT 64",
        ).expect("first filtered window").result.records;
        let ids = rows
            .iter()
            .map(|row| field_as_u64(row.get("value").expect("value")).expect("integer"))
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[2], 4091);
        assert!(ids[..2].contains(&1) && ids[..2].contains(&4093));
        assert!(Arc::ptr_eq(&fence, &cached().expect("still cached")));
    }

    #[test]
    fn revalidation_rejects_a_backing_with_an_unreported_tail() {
        use crate::storage::unified::SegmentManager;
        use hypertable_block_cache::{get_or_build_fence_for_topk, lookup_cached_fence};
        use reddb_engine::storage::scan_metrics::capture;

        let dir = tempfile::tempdir().unwrap();
        let mut opts = RedDBOptions::persistent(dir.path().join("short.rdb"));
        opts.bounded_disk_residency = true;
        let name = "short_history";
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            rt.execute_query("CREATE HYPERTABLE short_history TIME_COLUMN ts CHUNK_INTERVAL '10s'")
                .unwrap();
            rt.execute_query(&format!(
                "INSERT INTO short_history (ts, value, payload) VALUES (1,1,''),(2,2,''),(3,3,''),(4,4,''),(10000000005,42,'{}')",
                overflow_payload()
            ))
            .unwrap();
            rt.checkpoint().unwrap();
            assert_eq!(rt.columnar_chunk_count(name), 1);
        }
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let db = rt.db();
        let registry = db.hypertables();
        let spec = registry.get(name).unwrap();
        let chunks = registry.show_chunks(name);
        let contract = db.collection_contract_arc(name).unwrap();
        let manager = db.store().get_collection(name).unwrap();
        let short = Arc::new(SegmentManager::new(name));
        let expected = manager
            .try_with_pinned_backing(|view| {
                assert_eq!(view.total_entities(), 5);
                short.install_backing(
                    Arc::clone(view.source()),
                    view.root_page(),
                    view.format_version(),
                    view.read_bytes_max(),
                    4,
                );
                let mut cursor = view.source().cursor()?;
                let mut values = Vec::new();
                while let Some(record) = cursor.next_record(usize::MAX)? {
                    let entity = view.decode_base_record(&record, usize::MAX)?;
                    let EntityData::Row(row) = &entity.data else {
                        panic!()
                    };
                    if field_as_u64(row.get_field("ts").unwrap()) == Some(10_000_000_005) {
                        values.push(row.get_field("value").unwrap().clone());
                    }
                }
                Ok(values)
            })
            .unwrap()
            .unwrap();
        assert_eq!(expected, [Value::Integer(42)]);
        let (projection, scan) = capture(|| {
            verified_projection(
                &rt,
                registry,
                &spec,
                &chunks,
                &short,
                &contract,
                ProjectionRefresh::Reopen,
            )
        });
        assert_eq!(scan.projection_rows_checked, 4);
        short
            .try_with_pinned_backing(|view| {
                assert!(lookup_cached_fence(name, "ts", view).is_none());
                assert!(get_or_build_fence_for_topk(name, "ts", view, || false)?.is_none());
                Ok(())
            })
            .unwrap()
            .unwrap();
        assert!(projection.is_none());
        let result = rt
            .execute_query(
                "SELECT value FROM short_history WHERE ts = 10000000005 ORDER BY ts DESC LIMIT 10",
            )
            .unwrap()
            .result;
        assert_eq!(result.records.len(), expected.len());
        assert_eq!(result.records[0].get("value"), expected.first());
    }

    #[test]
    fn rechecking_a_seal_also_learns_the_physical_time_blocks() {
        use hypertable_block_cache::lookup_cached_fence;
        use reddb_engine::storage::scan_metrics::capture;

        let dir = tempfile::tempdir().unwrap();
        let mut opts = RedDBOptions::persistent(dir.path().join("cold.rdb"));
        opts.bounded_disk_residency = true;
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            rt.execute_query("CREATE HYPERTABLE cold TIME_COLUMN ts CHUNK_INTERVAL '1h'")
                .unwrap();
            rt.execute_query("INSERT INTO cold (ts, value) VALUES (5,1),(2,2),(7,3),(1,4)")
                .unwrap();
            rt.seal_hypertable_chunks("cold").unwrap();
            rt.checkpoint().unwrap();
            let db = rt.db();
            let mut seal = db.hypertables().projection_seal("cold").unwrap();
            seal.digest[0] ^= 1;
            db.hypertables().remember_projection_seal("cold", seal);
            db.persist_metadata().unwrap();
        }
        let (rt, boot) = capture(|| RedDBRuntime::with_options(opts).unwrap());
        assert_eq!(boot.projection_rows_checked, 4);
        let manager = rt.db().store().get_collection("cold").unwrap();
        let fence = manager
            .try_with_pinned_backing(|view| {
                Ok(lookup_cached_fence("cold", "ts", view).expect("already learned on reopen"))
            })
            .unwrap()
            .unwrap();
        assert_eq!(fence.total_rows, 4);
        assert_eq!((fence.blocks[0].min_ts, fence.blocks[0].max_ts), (1, 7));
    }

    fn overflow_payload() -> String {
        let mut seed = 42_u64;
        (0..32768)
            .map(|_| {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                char::from(b'A' + (seed >> 59) as u8)
            })
            .collect()
    }

    #[test]
    fn cold_topk_matches_a_full_decode_and_never_caches_a_cancelled_scan() {
        use hypertable_block_cache::{
            get_or_build_fence_for_topk, lookup_cached_fence, HypertableFenceLearner,
        };
        let dir = tempfile::tempdir().unwrap();
        let mut opts = RedDBOptions::persistent(dir.path().join("exact.rdb"));
        opts.bounded_disk_residency = true;
        let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        rt.execute_query("CREATE HYPERTABLE exact_ns TIME_COLUMN ts_ns CHUNK_INTERVAL '1h'")
            .unwrap();
        let base = 1_799_944_463_820_000_000i64;
        let overflow = overflow_payload();
        for start in (0..1025).step_by(205) {
            let rows = (start..start + 205)
                .map(|i| {
                    let ts = base + if i == 1024 { 1 } else { i };
                    let payload = if i == 2 { overflow.as_str() } else { "" };
                    format!("({ts}, {i}, '{payload}')")
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO exact_ns (ts_ns, value, payload) VALUES {rows}"
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let manager = rt.db().store().get_collection("exact_ns").unwrap();
        manager
            .try_with_pinned_backing(|view| {
                let mut calls = 0;
                let cancelled = get_or_build_fence_for_topk("exact_ns", "ts_ns", view, || {
                    calls += 1;
                    calls == 2
                })?;
                assert!(cancelled.is_none());
                assert_eq!(calls, 2);
                assert!(lookup_cached_fence("exact_ns", "ts_ns", view).is_none());
                let actual =
                    get_or_build_fence_for_topk("exact_ns", "ts_ns", view, || false)?.unwrap();
                let mut expected = HypertableFenceLearner::new("ts_ns");
                let mut cursor = view.source().cursor()?;
                while let Some(record) = cursor.next_record(usize::MAX)? {
                    expected.observe(&view.decode_base_record(&record, usize::MAX)?);
                }
                let expected = expected.finish(1025).unwrap();
                assert_eq!(actual.blocks, expected.blocks);
                assert_eq!(
                    actual.covers_count(1025, None),
                    expected.covers_count(1025, None)
                );
                Ok(())
            })
            .unwrap()
            .expect("disk backing");
        let sql = format!("SELECT value FROM exact_ns WHERE ts_ns >= {} AND ts_ns < {} ORDER BY ts_ns DESC LIMIT 10", base+1, base+2);
        let result = rt.execute_query(&sql).unwrap().result;
        let mut ids = result
            .records
            .iter()
            .map(|row| field_as_u64(row.get("value").unwrap()).unwrap())
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [1, 1024]);
    }

    /// B-588: a seal of an older version has no value types. The start and the
    /// checkpoints trust its blocks and compare no rows. The first SUM asks
    /// for the types of its table. Until they are found, a SUM over the blocks
    /// is a FLOAT, as in that version.
    #[test]
    fn the_first_sum_finds_the_value_types_of_an_older_seal() {
        use reddb_engine::storage::scan_metrics::capture;
        let dir = tempfile::tempdir().expect("tempdir");
        let opts = RedDBOptions::persistent(dir.path().join("older.rdb"));
        let open = || {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("open");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt
        };
        let tables = [
            ("whole", "(1,10),(2,20),(3,30),(4,40)", Value::Integer(100)),
            (
                "floats",
                "(1,1.0),(2,2.0),(3,3.0),(4,4.0)",
                Value::Float(10.0),
            ),
        ];
        let check = |rt: &RedDBRuntime, expected: [Option<SealedValueTypes>; 2]| {
            for ((table, _, sum), types) in tables.iter().zip(expected) {
                let db = rt.db();
                let projection = db.hypertables().sql_projection(table);
                assert_eq!(projection.expect("projection").value_types, types);
                let sum = match (types, sum) {
                    (None, Value::Integer(sum)) => Value::Float(*sum as f64),
                    (_, sum) => sum.clone(),
                };
                for filter in ["", " WHERE ts >= 1"] {
                    let sql = format!("SELECT SUM(value) AS s FROM {table}{filter}");
                    let result = rt.execute_query(&sql).expect("sum").result;
                    assert_eq!(result.records[0].get("s"), Some(&sum), "{types:?}: {sql}");
                }
            }
        };
        let wait = |rt: &RedDBRuntime, table: &str| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            let find = || {
                let db = rt.db();
                let projection = db.hypertables().sql_projection(table);
                projection.expect("projection").value_types
            };
            while find().is_none() {
                assert!(std::time::Instant::now() < deadline, "{table}: not found");
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        };
        let known = [
            Some(SealedValueTypes::Integers),
            Some(SealedValueTypes::Floats),
        ];
        {
            let rt = open();
            for (table, rows, _) in &tables {
                for sql in [
                    format!("CREATE HYPERTABLE {table} TIME_COLUMN ts CHUNK_INTERVAL '1h'"),
                    format!("INSERT INTO {table} (ts, value) VALUES {rows}"),
                ] {
                    rt.execute_query(&sql).expect("load");
                }
                assert_eq!(rt.seal_hypertable_chunks(table).expect("seal"), 1);
            }
            rt.checkpoint().expect("checkpoint");
            check(&rt, known);
            let db = rt.db();
            for (table, ..) in &tables {
                let mut seal = db.hypertables().projection_seal(table).expect("seal");
                seal.value_types = None;
                db.hypertables().remember_projection_seal(table, seal);
            }
            db.persist_metadata().expect("metadata");
        }
        {
            let (rt, boot) = capture(&open);
            assert_eq!(
                boot.projection_rows_checked, 0,
                "the start compares no rows"
            );
            let (_, checkpoint) = capture(|| rt.checkpoint().expect("checkpoint"));
            assert_eq!(checkpoint.projection_rows_checked, 0);
            for (table, ..) in &tables {
                rt.execute_query(&format!("SELECT COUNT(*) AS n FROM {table}"))
                    .expect("count");
            }
            assert!(rt.db().hypertables().take_wanted_value_types().is_empty());
            // Nobody asked before this start, so this one has to find them.
            check(&rt, [None, None]);
            wait(&rt, "whole");
            wait(&rt, "floats");
            check(&rt, known);
        }
        let (rt, boot) = capture(&open);
        assert_eq!(boot.projection_rows_checked, 0);
        check(&rt, known);
    }

    /// B-588: the types are read without a lock, so the table can change in
    /// the meantime. An answer about older rows must not be used for new ones.
    #[test]
    fn value_types_read_before_a_change_are_not_used_after_it() {
        const TABLE: &str = "CREATE HYPERTABLE m TIME_COLUMN ts CHUNK_INTERVAL '1h'";
        const ROW: &str = "INSERT INTO m (ts, value) VALUES (3, 0.0)";
        let run = |rt: &RedDBRuntime, sql: &str| {
            rt.execute_query(sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
        };
        // Name, statements, checkpoint, are the old rows still the base?
        let changes: [(&str, &[&str], bool, bool); 4] = [
            ("a new row in an old block", &[ROW], false, false),
            ("a new row and a checkpoint", &[ROW], true, false),
            (
                "a removed block",
                &["SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('m', 3600000000000) AS n"],
                false,
                true,
            ),
            (
                "another table with the same name",
                &[
                    "DROP TABLE m",
                    TABLE,
                    "INSERT INTO m (ts, value) VALUES (1,1.5),(2,2.5),(3,1.0)",
                ],
                true,
                false,
            ),
        ];
        for (name, statements, checkpoint, same_base) in changes {
            let dir = tempfile::tempdir().expect("tempdir");
            let opts = RedDBOptions::persistent(dir.path().join("changed.rdb"))
                .with_columnar_projection_size_floor_rows(1);
            let open = || {
                let rt = RedDBRuntime::with_options(opts.clone()).expect("open");
                run(&rt, "SET CONFIG runtime.result_cache.enabled = false");
                rt
            };
            {
                let rt = open();
                run(&rt, TABLE);
                run(
                    &rt,
                    "INSERT INTO m (ts, value) VALUES (1,10),(2,20),(3600000000001,30)",
                );
                assert_eq!(rt.seal_hypertable_chunks("m").expect("seal"), 2, "{name}");
                rt.checkpoint().expect("checkpoint");
                let db = rt.db();
                let mut seal = db.hypertables().projection_seal("m").expect("seal");
                seal.value_types = None;
                db.hypertables().remember_projection_seal("m", seal);
                db.persist_metadata().expect("metadata");
            }
            // The second question can't use the blocks, so it reads the rows.
            // The type can come later than the value, but never a wrong one.
            let check = |rt: &RedDBRuntime, when: &str| {
                let ask = |filter| {
                    let answer = run(rt, &format!("SELECT SUM(value) AS s FROM m{filter}"));
                    answer.result.records[0].get("s").cloned().expect("sum")
                };
                let rows = ask(" WHERE value >= 0");
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
                loop {
                    let blocks = ask("");
                    if blocks == rows {
                        break;
                    }
                    assert_eq!(field_as_f64(&blocks), field_as_f64(&rows), "{name}, {when}");
                    assert!(
                        matches!(blocks, Value::Float(_)) && std::time::Instant::now() < deadline,
                        "{name}, {when}: {blocks:?} instead of {rows:?}"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            };
            {
                let rt = open();
                let db = rt.db();
                let old = db.hypertables().sql_projection("m").expect("projection");
                assert_eq!(old.value_types, None, "{name}");
                let running = std::sync::atomic::AtomicBool::new(false);
                let read = || rt.sealed_value_types("m", &old, &running);
                let types = read().expect("types");
                assert_eq!(types, SealedValueTypes::Integers, "{name}");
                for sql in statements {
                    run(&rt, sql);
                }
                if checkpoint {
                    rt.seal_hypertable_chunks("m").expect("seal");
                    rt.checkpoint().expect("checkpoint");
                }
                assert_eq!(read().is_some(), same_base, "{name}");
                db.hypertables().remember_value_types("m", &old, types);
                db.persist_metadata().expect("metadata");
                check(&rt, "after the change");
                rt.checkpoint().expect("checkpoint");
                check(&rt, "after a checkpoint");
            }
            check(&open(), "after a restart");
        }
    }

    fn b78_parse_json_scalar(rt: &RedDBRuntime, sql: &str) -> crate::serde_json::Value {
        let res = rt.execute_query(sql).expect(sql);
        let val = res.result.records[0].get("j").expect("scalar column `j`");
        match val {
            Value::Text(s) => crate::serde_json::from_str(s.as_ref()).expect("valid JSON scalar"),
            other => panic!("expected JSON text scalar for `{sql}`, got {other:?}"),
        }
    }

    #[test]
    fn b78_default_off_reference_mode_has_zero_slots_and_zero_shadow() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query("CREATE TABLE ts_ref (series INT, ts BIGINT, val BIGINT, user_id BIGINT)")
            .expect("create table");
        const BASE: u64 = 1_797_721_200_000_000_000;
        for i in 0u64..120 {
            let ts = BASE + i * 1_000_000_000;
            rt.execute_query(&format!(
                "INSERT INTO ts_ref (series, ts, val, user_id) VALUES (0, {ts}, {}, {})",
                (i % 17) + 1,
                i % 30
            ))
            .expect("insert");
        }

        for step in 0u64..5 {
            let lo = BASE + step * 15_000_000_000;
            let hi = lo + 60_000_000_000;
            let out = b78_parse_json_scalar(
                &rt,
                &format!(
                    "SELECT TS_ADAPTIVE_WINDOW('ts_ref', 'ts', 'series', 0, 'val', {lo}, {hi}) AS j"
                ),
            );
            assert_eq!(out["served"].as_str(), Some("raw"));
            assert_eq!(out["shadow"], crate::serde_json::Value::Null);
            assert_eq!(out["slots"].as_u64(), Some(0));
            assert_eq!(out["bytes"].as_u64(), Some(0));
            assert_eq!(out["value"]["n"].as_u64(), Some(60));
        }

        let stats = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert_eq!(stats["mode"].as_str(), Some("off"));
        assert_eq!(stats["arm"].as_str(), Some("reference"));
        assert_eq!(stats["active_slots"].as_u64(), Some(0));
        assert_eq!(stats["bytes_used"].as_u64(), Some(0));
        assert_eq!(stats["shadow_checks"].as_u64(), Some(0));
        assert_eq!(stats["hits"].as_u64(), Some(0));

        // Exact COUNT(DISTINCT) must return exact cardinality (30) untouched.
        let cd = rt
            .execute_query(&format!(
                "SELECT COUNT(DISTINCT user_id) AS d FROM ts_ref WHERE series = 0 AND ts >= {BASE} AND ts < {}",
                BASE + 120_000_000_000
            ))
            .expect("exact count distinct");
        assert_eq!(cd.result.records[0].get("d"), Some(&Value::Integer(30)));
    }

    #[test]
    fn b78_admission_3_of_8_recency_2_and_explore_and_pairs_controls() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'opt_in'")
            .expect("opt_in");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.slots = 2")
            .expect("slots=2");
        rt.execute_query("CREATE TABLE ts_adm (series INT, ts BIGINT, val BIGINT)")
            .expect("create");

        const BASE: u64 = 1_797_721_200_000_000_000;
        const MIN: u64 = 60_000_000_000;
        for s in 0..8i64 {
            for m in 0..5u64 {
                let ts = BASE + m * MIN + 5_000_000_000;
                rt.execute_query(&format!(
                    "INSERT INTO ts_adm (series, ts, val) VALUES ({s}, {ts}, {})",
                    s * 10 + m as i64 + 1
                ))
                .expect("seed");
            }
        }

        // Control 1: pairs-only visits (each series visited only 2 consecutive steps -> NEVER admitted).
        for step in 0u64..8 {
            let pair = ((step / 2) * 2) as i64;
            let lo = BASE + step * 15_000_000_000;
            let hi = lo + 3 * MIN;
            for s in [pair, pair + 1] {
                let out = b78_parse_json_scalar(
                    &rt,
                    &format!(
                        "SELECT TS_ADAPTIVE_WINDOW('ts_adm', 'ts', 'series', {s}, 'val', {lo}, {hi}) AS j"
                    ),
                );
                assert_eq!(
                    out["served"].as_str(),
                    Some("raw"),
                    "pairs control must not admit"
                );
            }
        }
        let pair_stats = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert_eq!(pair_stats["admissions"].as_u64(), Some(0));
        assert_eq!(pair_stats["hits"].as_u64(), Some(0));

        // Control 2: stable (0, 1) + exploratory series changing every 2 steps.
        // Only (0, 1) must be admitted on step 2 (3rd tick), exploratory series NEVER admitted!
        rt.execute_query("SELECT TS_ADAPTIVE_RESET()")
            .expect("reset");
        for step in 0u64..8 {
            let lo = BASE + step * 15_000_000_000;
            let hi = lo + 3 * MIN;
            let explore = 2 + (step / 2) as i64;
            for s in [0i64, 1, explore] {
                let out = b78_parse_json_scalar(
                    &rt,
                    &format!(
                        "SELECT TS_ADAPTIVE_WINDOW('ts_adm', 'ts', 'series', {s}, 'val', {lo}, {hi}) AS j"
                    ),
                );
                if s <= 1 && step >= 2 {
                    assert_eq!(
                        out["served"].as_str(),
                        Some("candidate"),
                        "series {s} step {step}"
                    );
                } else {
                    assert_eq!(
                        out["served"].as_str(),
                        Some("raw"),
                        "series {s} step {step}"
                    );
                }
            }
        }
        let exp_stats = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert_eq!(exp_stats["admissions"].as_u64(), Some(2));
        assert_eq!(exp_stats["active_slots"].as_u64(), Some(2));
        assert!(exp_stats["hits"].as_u64().unwrap() >= 12);
    }

    #[test]
    fn b78_steady_late_arrivals_and_mutable_corrections_exact_parity_all_three_sources() {
        const BASE: u64 = 1_797_721_200_000_000_000;
        const MIN: u64 = 60_000_000_000;
        const STEP: u64 = 15_000_000_000;
        const WIN: u64 = 5 * MIN;

        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");

        // Source 1: CREATE TIMESERIES (native columns timestamp, metric, value).
        rt.execute_query("CREATE TIMESERIES ts_native")
            .expect("ts_native");
        // Source 2: CREATE HYPERTABLE (append-only + late arrivals).
        rt.execute_query("CREATE HYPERTABLE ts_hyper TIME_COLUMN ts CHUNK_INTERVAL '1h'")
            .expect("ts_hyper");
        // Source 3: Mutable CREATE TABLE (supports late arrivals + UPDATE + DELETE).
        rt.execute_query(
            "CREATE TABLE ts_mutable (id INT PRIMARY KEY, series INT, ts BIGINT, val BIGINT)",
        )
        .expect("ts_mutable");

        // Seed 6 minutes across 2 series (4 rows/min per series = 15s apart).
        let mut id = 1i64;
        for m in 0u64..6 {
            for q in 0u64..4 {
                let ts = BASE + m * MIN + q * STEP + 1_000_000_000;
                for s in 0i64..2 {
                    let v = (m as i64 * 100) + (q as i64 * 10) + s + 5;
                    rt.execute_query(&format!(
                        "INSERT INTO ts_native (timestamp, metric, value) VALUES ({ts}, 's{s}', {v})"
                    ))
                    .expect("seed native");
                    rt.execute_query(&format!(
                        "INSERT INTO ts_hyper (series, ts, val) VALUES ({s}, {ts}, {v})"
                    ))
                    .expect("seed hyper");
                    rt.execute_query(&format!(
                        "INSERT INTO ts_mutable (id, series, ts, val) VALUES ({id}, {s}, {ts}, {v})"
                    ))
                    .expect("seed mutable");
                    id += 1;
                }
            }
        }

        // Verify shadow mode (0 divergences!) and candidate opt_in mode exact parity with raw SQL
        // across steady advances, late arrivals, and mutable UPDATE/DELETE corrections!
        for mode in ["shadow", "opt_in"] {
            rt.execute_query("SELECT TS_ADAPTIVE_RESET()")
                .expect("reset");
            rt.execute_query(&format!(
                "SET CONFIG runtime.timeseries.adaptive_regions.mode = '{mode}'"
            ))
            .expect("set mode");
            rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.slots = 6")
                .expect("set slots");

            for step in 0u64..8 {
                let lo = BASE + step * STEP;
                let hi = lo + WIN;

                // On step 4: inject late arrivals into minute 2 across all 3 sources!
                if step == 4 {
                    let late_ts = BASE + 2 * MIN + 3_000_000_000;
                    rt.execute_query(&format!(
                        "INSERT INTO ts_native (timestamp, metric, value) VALUES ({late_ts}, 's0', 77)"
                    ))
                    .expect("late native");
                    rt.execute_query(&format!(
                        "INSERT INTO ts_hyper (series, ts, val) VALUES (0, {late_ts}, 77)"
                    ))
                    .expect("late hyper");
                    rt.execute_query(&format!(
                        "INSERT INTO ts_mutable (id, series, ts, val) VALUES ({id}, 0, {late_ts}, 77)"
                    ))
                    .expect("late mutable");
                    id += 1;
                }

                // On step 6: apply destructive UPDATE + DELETE corrections on mutable table!
                if step == 6 && mode == "shadow" {
                    rt.execute_query("UPDATE ts_mutable SET val = val + 50 WHERE id = 17")
                        .expect("update mutable");
                    rt.execute_query("DELETE FROM ts_mutable WHERE id = 19")
                        .expect("delete mutable");
                } else if step == 6 && mode == "opt_in" {
                    rt.execute_query("UPDATE ts_mutable SET val = val + 25 WHERE id = 21")
                        .expect("update mutable 2");
                    rt.execute_query("DELETE FROM ts_mutable WHERE id = 23")
                        .expect("delete mutable 2");
                }

                let native_sql = format!(
                    "SELECT COUNT(*) AS n, SUM(value) AS s, MIN(value) AS mn, MAX(value) AS mx, AVG(value) AS av \
                     FROM ts_native WHERE metric = 's0' AND timestamp >= {lo} AND timestamp < {hi}"
                );
                let hyper_sql = format!(
                    "SELECT COUNT(*) AS n, SUM(val) AS s, MIN(val) AS mn, MAX(val) AS mx, AVG(val) AS av \
                     FROM ts_hyper WHERE series = 0 AND ts >= {lo} AND ts < {hi}"
                );
                let mutable_sql = format!(
                    "SELECT COUNT(*) AS n, SUM(val) AS s, MIN(val) AS mn, MAX(val) AS mx, AVG(val) AS av \
                     FROM ts_mutable WHERE series = 0 AND ts >= {lo} AND ts < {hi}"
                );

                let r_native = rt
                    .execute_query(&native_sql)
                    .expect("native sql")
                    .result
                    .records[0]
                    .clone();
                let r_hyper = rt
                    .execute_query(&hyper_sql)
                    .expect("hyper sql")
                    .result
                    .records[0]
                    .clone();
                let r_mutable = rt
                    .execute_query(&mutable_sql)
                    .expect("mutable sql")
                    .result
                    .records[0]
                    .clone();

                assert_eq!(r_native.get("n"), r_hyper.get("n"));
                assert_eq!(r_native.get("av"), r_hyper.get("av"));
                // Native TimeSeries stores `value` as Float while Hypertable BIGINT is Integer.
                let as_f64 = |v: Option<&Value>| match v {
                    Some(Value::Integer(n)) => Some(*n as f64),
                    Some(Value::Float(f)) => Some(*f),
                    _ => None,
                };
                assert_eq!(as_f64(r_native.get("s")), as_f64(r_hyper.get("s")));
                assert_eq!(as_f64(r_native.get("mn")), as_f64(r_hyper.get("mn")));
                assert_eq!(as_f64(r_native.get("mx")), as_f64(r_hyper.get("mx")));
                assert!(r_mutable.get("n").is_some());
            }

            let stats = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
            assert_eq!(
                stats["shadow_divergences"].as_u64(),
                Some(0),
                "0 divergences in mode={mode}: {stats}"
            );
            if mode == "shadow" {
                assert!(
                    stats["shadow_checks"].as_u64().unwrap() > 0,
                    "shadow mode must evaluate candidates: {stats}"
                );
                assert_eq!(
                    stats["hits"].as_u64(),
                    Some(0),
                    "shadow mode must never serve candidate"
                );
            } else {
                assert!(
                    stats["hits"].as_u64().unwrap() > 0,
                    "opt_in mode must serve admitted windows: {stats}"
                );
                assert!(
                    stats["suffix_updates"].as_u64().unwrap() > 0,
                    "late arrival must trigger suffix append: {stats}"
                );
                assert!(
                    stats["destructive_rebuilds"].as_u64().unwrap() > 0,
                    "UPDATE/DELETE must trigger targeted minute rebuild: {stats}"
                );
            }
        }

        // Cross-check final window of `ts_mutable` in `opt_in` vs `off` (raw reference).
        let final_lo = BASE + 7 * STEP;
        let final_hi = final_lo + WIN;
        let check_sql = format!(
            "SELECT COUNT(*) AS n, SUM(val) AS s, MIN(val) AS mn, MAX(val) AS mx, AVG(val) AS av \
             FROM ts_mutable WHERE series = 0 AND ts >= {final_lo} AND ts < {final_hi}"
        );
        let opt_in_row = rt
            .execute_query(&check_sql)
            .expect("opt_in final")
            .result
            .records[0]
            .clone();
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'off'")
            .expect("off");
        let raw_row = rt
            .execute_query(&check_sql)
            .expect("raw final")
            .result
            .records[0]
            .clone();
        for col in ["n", "s", "mn", "mx", "av"] {
            assert_eq!(
                opt_in_row.get(col),
                raw_row.get(col),
                "opt_in must match raw SQL exactly on `{col}` after late+UPDATE+DELETE"
            );
        }
    }

    #[test]
    fn b78_strict_fallback_controls_ttl_active_txn_non_integer_and_budget_eviction() {
        const BASE: u64 = 1_797_721_200_000_000_000;
        const MIN: u64 = 60_000_000_000;

        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'opt_in'")
            .expect("opt_in");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.slots = 2")
            .expect("slots=2");

        // 1. Collection with default TTL must ALWAYS fail closed (`fallback = true`, `served = "raw"`).
        rt.execute_query("CREATE TIMESERIES ts_ttl RETENTION 1h")
            .expect("create ts_ttl");
        rt.execute_query(&format!(
            "INSERT INTO ts_ttl (timestamp, metric, value) VALUES ({BASE}, 's0', 10)"
        ))
        .expect("insert ttl");
        for step in 0u64..4 {
            let lo = BASE + step * 10_000_000_000;
            let hi = lo + 2 * MIN;
            let out = b78_parse_json_scalar(
                &rt,
                &format!(
                    "SELECT TS_ADAPTIVE_WINDOW('ts_ttl', 'timestamp', 'metric', 's0', 'value', {lo}, {hi}) AS j"
                ),
            );
            assert_eq!(out["served"].as_str(), Some("raw"));
            assert_eq!(out["fallback"].as_bool(), Some(true));
            assert_eq!(out["source_revision_confirmed"].as_bool(), Some(false));
        }

        // 2. Active explicit BEGIN transaction must ALWAYS fail closed (`fallback = true`).
        rt.execute_query("CREATE TABLE ts_tx (series INT, ts BIGINT, val BIGINT)")
            .expect("create ts_tx");
        for s in 0..3i64 {
            for m in 0u64..3 {
                rt.execute_query(&format!(
                    "INSERT INTO ts_tx (series, ts, val) VALUES ({s}, {}, {})",
                    BASE + m * MIN + 1_000_000_000,
                    s + 10
                ))
                .expect("seed tx");
            }
        }
        rt.execute_query("BEGIN").expect("begin");
        let tx_out = b78_parse_json_scalar(
            &rt,
            &format!(
                "SELECT TS_ADAPTIVE_WINDOW('ts_tx', 'ts', 'series', 0, 'val', {BASE}, {}) AS j",
                BASE + 3 * MIN
            ),
        );
        assert_eq!(tx_out["served"].as_str(), Some("raw"));
        assert_eq!(tx_out["fallback"].as_bool(), Some(true));
        rt.execute_query("ROLLBACK").expect("rollback");

        // 3. Non-integer (float) values fall back cleanly to general SQL aggregate executor.
        rt.execute_query("CREATE TABLE ts_float (series INT, ts BIGINT, val DOUBLE)")
            .expect("create float");
        rt.execute_query(&format!(
            "INSERT INTO ts_float (series, ts, val) VALUES (0, {BASE}, 1.25), (0, {}, 2.5)",
            BASE + 1_000_000_000
        ))
        .expect("insert float");
        let flt_res = rt
            .execute_query(&format!(
                "SELECT COUNT(*) AS n, SUM(val) AS s FROM ts_float WHERE series = 0 AND ts >= {BASE} AND ts < {}",
                BASE + 2 * MIN
            ))
            .expect("float sql");
        assert_eq!(flt_res.result.records[0].get("n"), Some(&Value::Integer(2)));
        assert_eq!(
            flt_res.result.records[0].get("s"),
            Some(&Value::Float(3.75))
        );

        // 4. Bounded slot + bytes budget eviction (`2 -> 1` slots).
        rt.execute_query("SELECT TS_ADAPTIVE_RESET()")
            .expect("reset");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.slots = 2")
            .expect("slots=2");
        for step in 0u64..4 {
            let lo = BASE + step * 5_000_000_000;
            let hi = lo + 3 * MIN;
            for s in 0..3i64 {
                let _ = b78_parse_json_scalar(
                    &rt,
                    &format!(
                        "SELECT TS_ADAPTIVE_WINDOW('ts_tx', 'ts', 'series', {s}, 'val', {lo}, {hi}) AS j"
                    ),
                );
            }
        }
        let st2 = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert!(st2["active_slots"].as_u64().unwrap() <= 2);
        assert!(st2["evictions"].as_u64().unwrap() >= 1);

        // Shrink budget to 1 slot -> must evict down to <= 1.
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.slots = 1")
            .expect("slots=1");
        let _ = b78_parse_json_scalar(
            &rt,
            &format!(
                "SELECT TS_ADAPTIVE_WINDOW('ts_tx', 'ts', 'series', 0, 'val', {BASE}, {}) AS j",
                BASE + 3 * MIN
            ),
        );
        let st1 = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert!(st1["active_slots"].as_u64().unwrap() <= 1);
    }

    #[test]
    fn b78_opt_in_dense_hll_threshold_sparse_control_and_sql_merge_eval() {
        const BASE: u64 = 1_797_721_200_000_000_000;
        const MIN: u64 = 60_000_000_000;
        const STEP: u64 = 15_000_000_000;

        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");

        // 1. SQL `TS_HLL_MERGE_EVAL` register-for-register parity across all 15 precisions p4..=18.
        for p in 4u8..=18u8 {
            let out = b78_parse_json_scalar(
                &rt,
                &format!("SELECT TS_HLL_MERGE_EVAL('[1,2,3,4,5]', '[4,5,6,7,8]', {p}) AS j"),
            );
            assert_eq!(out["precision"].as_u64(), Some(p as u64));
            let reg_hex = out["registers_hex"].as_str().expect("registers_hex");
            assert_eq!(reg_hex.len(), (1usize << p) * 2);
            let mut expected =
                crate::storage::primitives::HyperLogLog::with_precision(p).expect("hll");
            for u in 1u64..=8u64 {
                expected.add_u64_decimal(u);
            }
            assert_eq!(
                reg_hex,
                crate::storage::timeseries::adaptive_regions::encode_hex_lower(expected.as_bytes())
            );
            assert_eq!(
                out["digest"].as_str(),
                Some(expected.register_digest_hex().as_str())
            );
            assert_eq!(out["estimate"].as_u64(), Some(expected.count()));
        }

        // 2. HLL moving window requires explicit `hll_enabled = true` AND `>= hll_min_rows`.
        rt.execute_query("CREATE TABLE ts_hll (series INT, ts BIGINT, user_id BIGINT)")
            .expect("create ts_hll");
        // Seed 60 rows (sparse < default 8,192 threshold).
        for m in 0u64..3 {
            let mut vals = Vec::new();
            for i in 0u64..20 {
                let ts = BASE + m * MIN + i * 1_000_000_000;
                vals.push(format!("(0, {ts}, {})", m * 15 + i));
            }
            rt.execute_query(&format!(
                "INSERT INTO ts_hll (series, ts, user_id) VALUES {}",
                vals.join(",")
            ))
            .expect("seed sparse hll");
        }

        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'opt_in'")
            .expect("opt_in");
        // With `hll_enabled = false` (default): must fail closed (`fallback = true`).
        let disabled_out = b78_parse_json_scalar(
            &rt,
            &format!(
                "SELECT TS_ADAPTIVE_WINDOW('ts_hll', 'ts', 'series', 0, 'user_id', {BASE}, {}, 'hll') AS j",
                BASE + 3 * MIN
            ),
        );
        assert_eq!(disabled_out["served"].as_str(), Some("raw"));
        assert_eq!(disabled_out["fallback"].as_bool(), Some(true));

        // Enable HLL with default `hll_min_rows = 8192`: sparse 60 rows must be skipped (`hll_sparse_skips > 0`).
        rt.execute_query("SELECT TS_ADAPTIVE_RESET()")
            .expect("reset");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.hll_enabled = true")
            .expect("enable hll");
        for step in 0u64..4 {
            let lo = BASE + step * STEP;
            let hi = lo + 2 * MIN;
            let out = b78_parse_json_scalar(
                &rt,
                &format!(
                    "SELECT TS_ADAPTIVE_WINDOW('ts_hll', 'ts', 'series', 0, 'user_id', {lo}, {hi}, 'hll') AS j"
                ),
            );
            assert_eq!(
                out["served"].as_str(),
                Some("raw"),
                "sparse control must not admit HLL"
            );
        }
        let sparse_stats = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert!(sparse_stats["hll_sparse_skips"].as_u64().unwrap() >= 1);
        assert_eq!(sparse_stats["hll_hits"].as_u64(), Some(0));

        // Dense HLL test: verify shadow (0 divergences) + opt_in candidate hit + exact digest match!
        rt.execute_query("SELECT TS_ADAPTIVE_RESET()")
            .expect("reset");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.hll_min_rows = 20")
            .expect("lower min rows for unit test");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'shadow'")
            .expect("shadow");
        for step in 0u64..5 {
            let lo = BASE + step * STEP;
            let hi = lo + 2 * MIN;
            let out = b78_parse_json_scalar(
                &rt,
                &format!(
                    "SELECT TS_ADAPTIVE_WINDOW('ts_hll', 'ts', 'series', 0, 'user_id', {lo}, {hi}, 'hll') AS j"
                ),
            );
            assert_eq!(out["served"].as_str(), Some("raw"));
            if step >= 2 {
                assert_eq!(
                    out["shadow"], out["value"],
                    "shadow HLL digest+estimate parity"
                );
            }
        }
        let shadow_stats = b78_parse_json_scalar(&rt, "SELECT TS_ADAPTIVE_STATS() AS j");
        assert!(shadow_stats["shadow_checks"].as_u64().unwrap() >= 3);
        assert_eq!(shadow_stats["shadow_divergences"].as_u64(), Some(0));

        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'opt_in'")
            .expect("opt_in");
        let cand_lo = BASE + 5 * STEP;
        let cand_hi = cand_lo + 2 * MIN;
        let cand = b78_parse_json_scalar(
            &rt,
            &format!(
                "SELECT TS_ADAPTIVE_WINDOW('ts_hll', 'ts', 'series', 0, 'user_id', {cand_lo}, {cand_hi}, 'hll') AS j"
            ),
        );
        assert_eq!(cand["served"].as_str(), Some("candidate"));
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'off'")
            .expect("off");
        let ref_hll = b78_parse_json_scalar(
            &rt,
            &format!(
                "SELECT TS_ADAPTIVE_WINDOW('ts_hll', 'ts', 'series', 0, 'user_id', {cand_lo}, {cand_hi}, 'hll') AS j"
            ),
        );
        assert_eq!(
            cand["value"], ref_hll["value"],
            "dense HLL candidate == raw HLL"
        );
    }

    #[test]
    fn b79b_hypertable_filtered_top10_matches_oracle_chronological_late_shuffle_ties_overlay_and_reopen(
    ) {
        use crate::runtime::impl_timeseries::hypertable_block_cache as ht_cache;

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b79b_top10.rdb");
        let make_opts = || {
            let mut opts =
                crate::api::RedDBOptions::persistent(&db_path).with_memory_budget(64 * 1024 * 1024);
            opts.bounded_disk_residency = true;
            opts
        };

        const BASE_NS: i64 = 1_700_000_000_000_000_000;
        let run_oracle = |rows: &[(i64, u32, i64)], dev: u32, k: usize| -> Vec<(i64, i64)> {
            let mut m: Vec<(i64, i64)> = rows
                .iter()
                .filter(|&&(_, d, _)| d == dev)
                .map(|&(ts, _, v)| (ts, v))
                .collect();
            m.sort_by(|a, b| b.0.cmp(&a.0));
            m.truncate(k);
            m
        };
        let extract_pairs = |res: &crate::runtime::RuntimeQueryResult| -> Vec<(i64, i64)> {
            res.result
                .records
                .iter()
                .map(|r| {
                    let ts = match r.get("ts") {
                        Some(Value::Integer(n))
                        | Some(Value::BigInt(n))
                        | Some(Value::Timestamp(n)) => *n,
                        other => panic!("expected integer ts, got {other:?}"),
                    };
                    let val = match r.get("metric_val") {
                        Some(Value::Integer(n)) | Some(Value::BigInt(n)) => *n,
                        other => panic!("expected integer metric_val, got {other:?}"),
                    };
                    (ts, val)
                })
                .collect()
        };

        // 1. Chronological + 5% late-arrival + uniform-shuffle hypertables (2,600 rows = 11 blocks).
        let mut chrono_rows: Vec<(i64, u32, i64)> = Vec::new();
        let mut late_rows: Vec<(i64, u32, i64)> = Vec::new();
        let mut shuffle_rows: Vec<(i64, u32, i64)> = Vec::new();
        for i in 0..2_600usize {
            let row = (BASE_NS + (i as i64) * 1_000_000, (i % 16) as u32, i as i64);
            chrono_rows.push(row);
            late_rows.push(row);
            shuffle_rows.push(row);
        }
        // 5% late arrivals
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        for i in 20..late_rows.len() {
            if i % 20 == 0 {
                rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let back = 1 + (rng as usize % i.min(400));
                late_rows.swap(i, i - back);
            }
        }
        // Uniform Fisher-Yates shuffle
        let mut srng = 0xD1B5_4A32_D192_ED03u64;
        for i in (1..shuffle_rows.len()).rev() {
            srng = srng
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let j = (srng as usize) % (i + 1);
            shuffle_rows.swap(i, j);
        }

        let seed_ht = |rt: &RedDBRuntime, name: &str, rows: &[(i64, u32, i64)]| {
            rt.execute_query(&format!(
                "CREATE HYPERTABLE {name} TIME_COLUMN ts CHUNK_INTERVAL '10s'"
            ))
            .expect("create hypertable");
            for chunk in rows.chunks(250) {
                let vals = chunk
                    .iter()
                    .map(|(ts, d, v)| format!("({ts}, {d}, {v})"))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO {name} (ts, device_id, metric_val) VALUES {vals}"
                ))
                .expect("bulk insert hypertable");
            }
        };

        {
            let rt = RedDBRuntime::with_options(make_opts()).expect("open");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            seed_ht(&rt, "ht_chrono", &chrono_rows);
            seed_ht(&rt, "ht_late", &late_rows);
            seed_ht(&rt, "ht_shuf", &shuffle_rows);

            // Exact ties spanning block boundaries.
            let mut tie_rows = Vec::new();
            for i in 0..1_200usize {
                let ts = if i >= 900 {
                    BASE_NS + 999_000_000
                } else {
                    BASE_NS + (i as i64) * 1_000
                };
                tie_rows.push((ts, (i % 4) as u32, i as i64));
            }
            seed_ht(&rt, "ht_ties", &tie_rows);

            // Checkpoint to paged backing storage.
            rt.checkpoint().expect("checkpoint");
            assert!(
                rt.db()
                    .store()
                    .get_collection("ht_chrono")
                    .unwrap()
                    .has_backing(),
                "ht_chrono must be backed after checkpoint"
            );

            // Verify chronological Top-10 skips blocks and matches oracle for all 16 devices.
            let before = ht_cache::telemetry_snapshot();
            for dev in 0..16u32 {
                let res = rt
                    .execute_query(&format!(
                        "SELECT ts, metric_val FROM ht_chrono WHERE device_id = {dev} ORDER BY ts DESC LIMIT 10"
                    ))
                    .expect("chrono top10");
                assert_eq!(extract_pairs(&res), run_oracle(&chrono_rows, dev, 10));
            }
            let after_chrono = ht_cache::telemetry_snapshot();
            assert!(
                after_chrono.topk_admitted > before.topk_admitted,
                "chronological Top-10 must admit block-skipping"
            );
            assert!(
                after_chrono.topk_blocks_skipped > before.topk_blocks_skipped,
                "chronological Top-10 must skip occluded blocks"
            );
            assert!(
                after_chrono.topk_early_stops > before.topk_early_stops,
                "chronological Top-10 must prefix early-stop"
            );

            // Verify 5% late arrivals match oracle for all 16 devices.
            for dev in 0..16u32 {
                let res = rt
                    .execute_query(&format!(
                        "SELECT ts, metric_val FROM ht_late WHERE device_id = {dev} ORDER BY ts DESC LIMIT 10"
                    ))
                    .expect("late top10");
                assert_eq!(extract_pairs(&res), run_oracle(&late_rows, dev, 10));
            }

            // Verify uniform shuffle auto-disables and preserves exact parity.
            let before_shuf = ht_cache::telemetry_snapshot();
            for dev in 0..6u32 {
                let res = rt
                    .execute_query(&format!(
                        "SELECT ts, metric_val FROM ht_shuf WHERE device_id = {dev} ORDER BY ts DESC LIMIT 10"
                    ))
                    .expect("shuffle top10");
                assert_eq!(extract_pairs(&res), run_oracle(&shuffle_rows, dev, 10));
            }
            let after_shuf = ht_cache::telemetry_snapshot();
            assert!(
                after_shuf.topk_auto_disabled > before_shuf.topk_auto_disabled,
                "uniform shuffle must trigger Top-K auto-disable"
            );

            // Verify exact ts ties across block boundaries with secondary tie-breaker.
            let tie_res = rt
                .execute_query(
                    "SELECT ts, metric_val FROM ht_ties WHERE device_id = 1 ORDER BY ts DESC, metric_val ASC LIMIT 10",
                )
                .expect("tie top10");
            let mut expected_ties: Vec<(i64, i64)> = tie_rows
                .iter()
                .filter(|&&(_, d, _)| d == 1)
                .map(|&(ts, _, v)| (ts, v))
                .collect();
            expected_ties.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            expected_ties.truncate(10);
            assert_eq!(extract_pairs(&tie_res), expected_ties);

            // Sparse window (< K rows).
            let sparse_res = rt
                .execute_query(&format!(
                    "SELECT ts, metric_val FROM ht_chrono WHERE device_id = 3 AND ts >= {} ORDER BY ts DESC LIMIT 10",
                    BASE_NS + 2_570 * 1_000_000
                ))
                .expect("sparse window top10");
            let expected_sparse: Vec<(i64, i64)> = chrono_rows
                .iter()
                .filter(|&&(ts, d, _)| d == 3 && ts >= BASE_NS + 2_570 * 1_000_000)
                .map(|&(ts, _, v)| (ts, v))
                .rev()
                .collect();
            assert!(expected_sparse.len() < 10);
            assert_eq!(extract_pairs(&sparse_res), expected_sparse);

            // Dirty overlay write AFTER checkpoint (uncheckpointed new latest row!) must appear first.
            let overlay_ts = BASE_NS + 9_999_000_000;
            rt.execute_query(&format!(
                "INSERT INTO ht_chrono (ts, device_id, metric_val) VALUES ({overlay_ts}, 7, 999999)"
            ))
            .expect("insert overlay row");
            chrono_rows.push((overlay_ts, 7, 999_999));
            let overlay_res = rt
                .execute_query(
                    "SELECT ts, metric_val FROM ht_chrono WHERE device_id = 7 ORDER BY ts DESC LIMIT 10",
                )
                .expect("overlay top10");
            assert_eq!(extract_pairs(&overlay_res), run_oracle(&chrono_rows, 7, 10));
            assert_eq!(extract_pairs(&overlay_res)[0], (overlay_ts, 999_999));

            rt.checkpoint().expect("checkpoint before reopen");
        }

        // Cold reopen: exact Top-10 parity and zero leaked strong refs to backing.source!
        let rt = RedDBRuntime::with_options(make_opts()).expect("reopen");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        let reopened_res = rt
            .execute_query(
                "SELECT ts, metric_val FROM ht_chrono WHERE device_id = 7 ORDER BY ts DESC LIMIT 10",
            )
            .expect("reopen top10");
        assert_eq!(
            extract_pairs(&reopened_res),
            run_oracle(&chrono_rows, 7, 10)
        );
        assert!(
            rt.db()
                .store()
                .get_collection("ht_chrono")
                .unwrap()
                .backing_is_free(),
            "hypertable block cache must never hold strong references to backing.source"
        );
    }

    #[test]
    fn b79b_two_device_same_ts_sealed_count_negative_control() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b79b_sealed_neg.rdb");
        let mut opts =
            crate::api::RedDBOptions::persistent(&db_path).with_memory_budget(64 * 1024 * 1024);
        opts.bounded_disk_residency = true;

        let rt = RedDBRuntime::with_options(opts).expect("open");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE HYPERTABLE neg_ht TIME_COLUMN ts CHUNK_INTERVAL '10s'")
            .expect("create");
        let base = 1_700_000_000_000_000_000i64;
        for i in 0..100i64 {
            let ts = base + i * 1_000_000_000;
            rt.execute_query(&format!(
                "INSERT INTO neg_ht (ts, device_id, metric_val) VALUES ({ts}, 1, 10), ({ts}, 2, 20)"
            ))
            .expect("insert pair");
        }
        rt.checkpoint().expect("checkpoint");

        // Two devices share identical timestamps in [t1, t2): COUNT(*) with device_id = 1
        // MUST return 20 (never 40!).
        let t1 = base + 20 * 1_000_000_000;
        let t2 = base + 40 * 1_000_000_000;
        let res = rt
            .execute_query(&format!(
                "SELECT COUNT(*) AS n FROM neg_ht WHERE device_id = 1 AND ts >= {t1} AND ts < {t2}"
            ))
            .expect("count");
        assert_eq!(res.result.records[0].get("n"), Some(&Value::Integer(20)));
    }

    #[test]
    fn b79b_hypertable_windowed_group_by_exact_sql_parity_and_selectivity_gate() {
        use crate::runtime::impl_timeseries::hypertable_block_cache as ht_cache;

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b79b_agg.rdb");
        let make_opts = || {
            let mut opts =
                crate::api::RedDBOptions::persistent(&db_path).with_memory_budget(64 * 1024 * 1024);
            opts.bounded_disk_residency = true;
            opts
        };

        const BASE_NS: i64 = 1_700_000_000_000_000_000;
        let extract_groups =
            |res: &crate::runtime::RuntimeQueryResult| -> Vec<(i64, i64, u64, i64, i64)> {
                let mut out: Vec<(i64, i64, u64, i64, i64)> = res
                    .result
                    .records
                    .iter()
                    .map(|r| {
                        let dev = match r.get("device_id") {
                            Some(Value::Integer(n)) => *n,
                            other => panic!("device_id: {other:?}"),
                        };
                        let n = match r.get("n") {
                            Some(Value::Integer(v)) => *v,
                            other => panic!("n: {other:?}"),
                        };
                        let avg_bits = match r.get("avg_v") {
                            Some(Value::Float(f)) => f.to_bits(),
                            other => panic!("avg_v: {other:?}"),
                        };
                        let min_v = match r.get("min_v") {
                            Some(Value::Integer(v)) => *v,
                            other => panic!("min_v: {other:?}"),
                        };
                        let max_v = match r.get("max_v") {
                            Some(Value::Integer(v)) => *v,
                            other => panic!("max_v: {other:?}"),
                        };
                        (dev, n, avg_bits, min_v, max_v)
                    })
                    .collect();
                out.sort_by_key(|t| t.0);
                out
            };

        // 16 devices, 3,200 rows (13 blocks), nanosecond precision boundaries including +/- 1 ns.
        let t_lo = BASE_NS + 1_000_000_000;
        let t_hi = BASE_NS + 1_800_000_000;
        let mut rows: Vec<(i64, i64, i64)> = Vec::new();
        for i in 0..3_200i64 {
            let ts = BASE_NS + i * 1_000_000;
            rows.push((ts, i % 16, (i * 17) % 10_000 - 5_000));
        }
        // Boundary precision test points at exact +/- 1 ns around t_lo and t_hi (fails if compared via f64!).
        rows.push((t_lo - 1, 0, 77_777));
        rows.push((t_lo, 0, 111));
        rows.push((t_hi, 0, 222));
        rows.push((t_hi + 1, 0, 88_888));

        let compute_oracle =
            |data: &[(i64, i64, i64)], lo: i64, hi: i64| -> Vec<(i64, i64, u64, i64, i64)> {
                let mut by_dev: std::collections::BTreeMap<i64, (i64, f64, i64, i64)> =
                    std::collections::BTreeMap::new();
                for &(ts, dev, val) in data {
                    if ts >= lo && ts <= hi {
                        let e = by_dev.entry(dev).or_insert((0, 0.0, val, val));
                        e.0 += 1;
                        e.1 += val as f64;
                        if val < e.2 {
                            e.2 = val;
                        }
                        if val > e.3 {
                            e.3 = val;
                        }
                    }
                }
                by_dev
                    .into_iter()
                    .map(|(dev, (n, sum, mn, mx))| (dev, n, (sum / n as f64).to_bits(), mn, mx))
                    .collect()
            };

        let narrow_sql = format!(
            "SELECT device_id, COUNT(*) AS n, AVG(metric_val) AS avg_v, MIN(metric_val) AS min_v, MAX(metric_val) AS max_v \
             FROM ht_agg WHERE ts >= {t_lo} AND ts <= {t_hi} GROUP BY device_id"
        );
        let wide_lo = BASE_NS + 100_000_000;
        let wide_hi = BASE_NS + 3_100_000_000;
        let wide_sql = format!(
            "SELECT device_id, COUNT(*) AS n, AVG(metric_val) AS avg_v, MIN(metric_val) AS min_v, MAX(metric_val) AS max_v \
             FROM ht_agg WHERE ts >= {wide_lo} AND ts <= {wide_hi} GROUP BY device_id"
        );

        {
            let mut rt = RedDBRuntime::with_options(make_opts()).expect("open");
            // The clean-up of the row deleted below can meet one of the reads.
            // It then leaves that row in memory, and the read can't learn the
            // limits of the block.
            rt.stop_background_tasks_for_test();
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query("CREATE HYPERTABLE ht_agg TIME_COLUMN ts CHUNK_INTERVAL '10s'")
                .expect("create");
            for chunk in rows.chunks(250) {
                let vals = chunk
                    .iter()
                    .map(|(ts, d, v)| format!("({ts}, {d}, {v})"))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO ht_agg (ts, device_id, metric_val) VALUES {vals}"
                ))
                .expect("insert");
            }
            // Also test xmax != 0 dead MVCC versions surviving in backing tree!
            rt.execute_query("ALTER TABLE ht_agg SET APPEND_ONLY = false")
                .expect("disable append_only");
            rt.execute_query(&format!(
                "DELETE FROM ht_agg WHERE ts = {t_lo} AND device_id = 0 AND metric_val = 111"
            ))
            .expect("delete one boundary row");
            rows.retain(|&(ts, d, v)| !(ts == t_lo && d == 0 && v == 111));

            // Mixed-type timestamp fallback table (must NEVER corrupt fence or drop rows).
            rt.execute_query("CREATE HYPERTABLE ht_mixed TIME_COLUMN ts CHUNK_INTERVAL '10s'")
                .expect("create mixed");
            rt.execute_query(&format!(
                "INSERT INTO ht_mixed (ts, device_id, metric_val) VALUES ({t_lo}, 1, 10), ('not-an-int', 1, 20)"
            ))
            .expect("insert mixed");

            rt.checkpoint().expect("checkpoint");

            let expected_narrow = compute_oracle(&rows, t_lo, t_hi);
            let expected_wide = compute_oracle(&rows, wide_lo, wide_hi);

            // Read #1: learns block fence inline during canonical scan.
            let t0 = ht_cache::telemetry_snapshot();
            let r1 = rt.execute_query(&narrow_sql).expect("agg read 1");
            let t1 = ht_cache::telemetry_snapshot();
            assert_eq!(
                extract_groups(&r1),
                expected_narrow,
                "read #1 exact bit-level parity"
            );
            assert!(
                t1.agg_fences_learned > t0.agg_fences_learned,
                "first eligible windowed GROUP BY must learn block fence inline"
            );

            // Read #2: admits block-skipping cursor (<= 75% blocks intersected) and matches read #1 bit-for-bit!
            let r2 = rt.execute_query(&narrow_sql).expect("agg read 2");
            let t2 = ht_cache::telemetry_snapshot();
            assert_eq!(
                extract_groups(&r2),
                expected_narrow,
                "read #2 exact bit-level parity"
            );
            assert!(
                t2.agg_fence_admitted > t1.agg_fence_admitted,
                "second windowed GROUP BY must admit block skipping"
            );
            assert!(
                t2.agg_blocks_skipped > t1.agg_blocks_skipped,
                "narrow window must skip out-of-window blocks"
            );

            // Wide window (> 75% blocks): selectivity gate MUST reject block-skipping and still match bit-for-bit!
            let r_wide = rt.execute_query(&wide_sql).expect("agg wide");
            let t3 = ht_cache::telemetry_snapshot();
            assert_eq!(
                extract_groups(&r_wide),
                expected_wide,
                "wide window exact parity"
            );
            assert!(
                t3.agg_fence_rejected_selectivity > t2.agg_fence_rejected_selectivity,
                "wide window > 75% blocks must be rejected by pre-committed selectivity gate"
            );

            // Post-checkpoint dirty overlay write inside [t_lo, t_hi] must still admit block-skipping
            // via the ascending EntityId 2-way merge and match the exact oracle bit-for-bit!
            let overlay_ts = t_lo + 123_456;
            rt.execute_query(&format!(
                "INSERT INTO ht_agg (ts, device_id, metric_val) VALUES ({overlay_ts}, 5, 4242)"
            ))
            .expect("insert overlay agg row");
            rows.push((overlay_ts, 5, 4242));
            let expected_narrow_overlay = compute_oracle(&rows, t_lo, t_hi);
            let r_overlay = rt.execute_query(&narrow_sql).expect("agg overlay");
            let t4 = ht_cache::telemetry_snapshot();
            assert_eq!(
                extract_groups(&r_overlay),
                expected_narrow_overlay,
                "post-checkpoint overlay write exact bit-level parity"
            );
            assert!(
                t4.agg_fence_admitted > t3.agg_fence_admitted,
                "post-checkpoint overlay write must still admit block skipping"
            );
            rt.checkpoint().expect("checkpoint before reopen");

            // Mixed-type timestamp collection falls back cleanly without failing.
            let mixed = rt
                .execute_query("SELECT COUNT(*) AS n FROM ht_mixed")
                .expect("mixed count");
            assert_eq!(mixed.result.records[0].get("n"), Some(&Value::Integer(2)));
        }

        // Cold reopen: learns fresh fence on read #1, admits on read #2, bit-exact parity + backing_is_free!
        let rt = RedDBRuntime::with_options(make_opts()).expect("reopen");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        let expected_narrow = compute_oracle(&rows, t_lo, t_hi);
        let ro1 = rt.execute_query(&narrow_sql).expect("reopen read 1");
        let ro2 = rt.execute_query(&narrow_sql).expect("reopen read 2");
        assert_eq!(extract_groups(&ro1), expected_narrow);
        assert_eq!(extract_groups(&ro2), expected_narrow);
        assert!(
            rt.db()
                .store()
                .get_collection("ht_agg")
                .unwrap()
                .backing_is_free(),
            "hypertable block cache must never retain backing.source after queries"
        );
    }

    #[test]
    fn b113_prometheus_metrics_exposes_hypertable_zone_blocks_and_projection_cache() {
        use crate::api::RedDBOptions;
        use crate::server::RedDBServer;

        fn scrape_metric(rt: &RedDBRuntime, name: &str) -> u64 {
            let resp = RedDBServer::new(rt.clone()).handle_metrics();
            assert_eq!(resp.status, 200);
            let body = String::from_utf8(resp.body.to_vec()).expect("utf8 metrics");
            assert!(
                body.contains(&format!("# HELP {name} "))
                    && body.contains(&format!("# TYPE {name} counter")),
                "missing HELP/TYPE header for `{name}` in /metrics"
            );
            for line in body.lines() {
                if let Some(rest) = line.strip_prefix(name) {
                    if let Some(val_str) = rest.strip_prefix(' ') {
                        return val_str.trim().parse::<u64>().unwrap_or_else(|e| {
                            panic!("invalid value for `{name}` ({line}): {e}")
                        });
                    }
                }
            }
            panic!("metric `{name}` not found in /metrics:\n{body}");
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b113_ht_metrics.rdb");
        let mut opts = RedDBOptions::persistent(&db_path).with_memory_budget(64 * 1024 * 1024);
        opts.bounded_disk_residency = true;
        let rt = RedDBRuntime::with_options(opts).expect("open paged runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE HYPERTABLE b113_ht TIME_COLUMN ts CHUNK_INTERVAL '1h'")
            .expect("create hypertable");

        let base_ts: i64 = 1_700_000_000_000_000_000;
        let step_ns: i64 = 1_000_000_000;
        let total_rows = 2_048usize;
        for batch_start in (0..total_rows).step_by(256) {
            let batch_end = (batch_start + 256).min(total_rows);
            let mut values = Vec::with_capacity(batch_end - batch_start);
            for i in batch_start..batch_end {
                let ts = base_ts + (i as i64) * step_ns;
                values.push(format!("({ts}, {}, {})", i % 16, (i % 100) + 1));
            }
            rt.execute_query(&format!(
                "INSERT INTO b113_ht (ts, device_id, metric_val) VALUES {}",
                values.join(", ")
            ))
            .expect("insert hypertable batch");
        }
        rt.checkpoint().expect("checkpoint paged hypertable");

        let t_lo = base_ts + 1_024 * step_ns;
        let t_hi = base_ts + 1_150 * step_ns;
        let narrow_agg = format!(
            "SELECT COUNT(*) AS n, SUM(metric_val) AS s FROM b113_ht WHERE ts >= {t_lo} AND ts <= {t_hi}"
        );

        let before_rebuilds = scrape_metric(&rt, "reddb_hypertable_projection_rebuilds_total");
        let before_hits = scrape_metric(&rt, "reddb_hypertable_projection_hits_total");
        let before_total_blocks = scrape_metric(&rt, "reddb_hypertable_zone_blocks_total");
        let before_cand_blocks = scrape_metric(&rt, "reddb_hypertable_zone_blocks_candidate_total");

        // Query #1 learns and caches the block fence (projection rebuild).
        let r1 = rt.execute_query(&narrow_agg).expect("narrow agg 1");
        assert_eq!(r1.result.records[0].get("n"), Some(&Value::Integer(127)));
        let after1_rebuilds = scrape_metric(&rt, "reddb_hypertable_projection_rebuilds_total");
        assert!(
            after1_rebuilds > before_rebuilds,
            "first query must increment reddb_hypertable_projection_rebuilds_total (before={before_rebuilds}, after={after1_rebuilds})"
        );

        // Query #2 hits the cached block fence and skips non-overlapping physical blocks!
        let r2 = rt.execute_query(&narrow_agg).expect("narrow agg 2");
        assert_eq!(r2.result.records[0].get("n"), Some(&Value::Integer(127)));
        let after2_hits = scrape_metric(&rt, "reddb_hypertable_projection_hits_total");
        let after2_total_blocks = scrape_metric(&rt, "reddb_hypertable_zone_blocks_total");
        let after2_cand_blocks = scrape_metric(&rt, "reddb_hypertable_zone_blocks_candidate_total");

        let delta_total = after2_total_blocks - before_total_blocks;
        let delta_cand = after2_cand_blocks - before_cand_blocks;
        assert!(
            after2_hits > before_hits,
            "second query must increment reddb_hypertable_projection_hits_total (before={before_hits}, after={after2_hits})"
        );
        assert!(
            delta_total >= 8,
            "expected >= 8 total zone blocks evaluated on /metrics, got {delta_total}"
        );
        assert!(
            delta_cand > 0 && delta_cand < delta_total,
            "expected candidate blocks ({delta_cand}) to be strictly less than total zone blocks ({delta_total})"
        );
    }
}
