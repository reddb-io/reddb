use crate::catalog::{AnalyticalStorageConfig, CollectionModel};
use crate::physical::CollectionContract;
use crate::runtime::schema_vocabulary::DdlEvent;
use crate::runtime::write_gate::WriteKind;
use crate::storage::timeseries::chunk::{
    self, ts_clock_count_enabled, ClockScheduleProof, PrunedColumnScan, SealedChunkStorage,
};
use crate::storage::timeseries::hypertable::{SealedColumnBlock, SqlProjection};
use crate::storage::timeseries::retention::DownsamplePolicy;
use crate::storage::timeseries::{
    ChunkFormat, ChunkId, ChunkMeta, HypertableRegistry, HypertableSpec, TimeSeriesChunk,
    DEFAULT_TIMESERIES_CHUNK_INTERVAL_NS,
};
use crate::storage::unified::{SegmentManager, UnifiedStore};
use crate::storage::RowData;
use reddb_file::physical_metadata::{ProjectionSeal, SealedValueTypes as Svt};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use super::*;

const TS_META: &str = "red.timeseries.meta";
pub(super) const TIMESERIES_SERIES_COLLECTION: &str = "red.timeseries.series";
const TS_SERIES: &str = TIMESERIES_SERIES_COLLECTION;
const TS_TAG_IDX: &str = "red.timeseries.tag_index";
const TS_MAX_SERIES_CFG: &str = "storage.time_series.max_series_per_collection";
const DEF_MAX_SERIES: usize = 1_000_000;

#[cfg(test)]
thread_local! {
    static REVALIDATE_SEALED_PROJECTIONS_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static VERIFIED_PROJECTION_FULL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TIME_BLOCK_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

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

type Res<T = ()> = RedDBResult<T>;
type Store = UnifiedStore;
type Mgr = SegmentManager;
type Tags = HashMap<String, String>;
type Ue = UnifiedEntity;
type Rt = RedDBRuntime;
type Reg = HypertableRegistry;
type Spec = HypertableSpec;
type CContract = CollectionContract;
type Stamp = crate::storage::unified::store::ConfigStamp;

fn int_err(e: impl std::fmt::Display) -> RedDBError {
    RedDBError::internal(e)
}

struct ExactSumBound {
    scale: f64,
    units: f64,
    types: Option<Svt>,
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
        field_as_f64(value).is_some_and(|v| self.include_number(v))
    }
    fn include_type(&mut self, value: &Value) {
        let t = if matches!(value, Value::Float(_)) {
            Svt::Floats
        } else {
            Svt::Integers
        };
        self.types = Some(self.types.filter(|&s| s != t).map_or(t, |_| Svt::Mixed));
    }
    fn types(&self) -> Svt {
        self.types.unwrap_or(Svt::Mixed)
    }
    fn include_number(&mut self, value: f64) -> bool {
        if !value.is_finite() {
            return false;
        }
        let (limit, mut scaled) = ((1u64 << 53) as f64, value.abs() * self.scale);
        while scaled.fract() != 0.0 {
            if self.scale >= limit {
                return false;
            }
            (self.scale, scaled, self.units) = (self.scale * 2.0, scaled * 2.0, self.units * 2.0);
        }
        if scaled >= limit - self.units {
            return false;
        }
        self.units += scaled;
        true
    }
}

#[derive(Default)]
struct SealOut {
    chunks: usize,
    columnar: usize,
}

fn ok_msg(raw: &str, msg: &str, stmt: &'static str) -> RuntimeQueryResult {
    RuntimeQueryResult::ok_message(raw.to_string(), msg, stmt)
}

fn chunks_disjoint(chunks: &[ChunkMeta]) -> bool {
    chunks
        .windows(2)
        .all(|p| p[0].end_ns_exclusive <= p[1].id.start_ns)
}

fn is_sealed_col(c: &ChunkMeta) -> bool {
    c.sealed && c.columnar_page.is_some()
}

fn is_sql_time_row(row: &RowData, col: &str) -> bool {
    matches!(
        row.get_field(col),
        Some(Value::Integer(_) | Value::BigInt(_))
    ) && !matches!(row.get_field("body"), Some(Value::Json(_)))
}

fn record_writer(range: &mut Option<(u64, u64)>, xmin: u64) {
    if xmin != 0 {
        let (lo, hi) = range.get_or_insert((xmin, xmin));
        (*lo, *hi) = ((*lo).min(xmin), (*hi).max(xmin));
    }
}

fn base_projection(mgr: &Arc<Mgr>, backing: Option<u64>, tc: String, cap: usize) -> SqlProjection {
    SqlProjection {
        source: Arc::downgrade(mgr),
        revisions: mgr.checkpoint_revisions(),
        backing_revision: backing,
        writer_range: None,
        time_column: tc,
        rows: 0,
        sum_exact: true,
        value_types: None,
        blocks: Vec::with_capacity(cap),
        unsealed_windows: Vec::new(),
    }
}

fn build_ts_chunk(name: &str, points: &[(u64, f64)]) -> TimeSeriesChunk {
    let mut chunk =
        TimeSeriesChunk::with_max_points(name.to_string(), HashMap::new(), points.len().max(1));
    for &(ts, v) in points {
        chunk.append(ts, v);
    }
    chunk
}

fn infer_clock_proof(c: &TimeSeriesChunk, reg: &HypertableRegistry) -> Option<ClockScheduleProof> {
    if !ts_clock_count_enabled() || reg.is_clock_proof_pressure_shed() {
        return None;
    }
    c.sorted_timestamps()
        .and_then(ClockScheduleProof::infer_from_sorted)
}

impl RedDBRuntime {
    pub fn execute_create_timeseries(
        &self,
        raw_query: &str,
        query: &CreateTimeSeriesQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        let name = &query.name;
        crate::bail_if!(
            super::impl_ddl::is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        for spec in &query.downsample_policies {
            DownsamplePolicy::parse(spec)
                .ok_or_else(|| crate::err!(Query, "invalid downsample policy '{spec}'"))?;
        }
        let db = self.inner.db.snapshot();
        let st = db.store();
        if st.get_collection(name).is_some() {
            let msg = format!("timeseries '{name}' already exists");
            crate::bail_if!(!query.if_not_exists, RedDBError::query(msg));
            return Ok(ok_msg(raw_query, &msg, "create"));
        }
        self.refuse_name_of_a_view(name)?;
        st.create_collection(name).map_err(int_err)?;
        if let Some(ttl_ms) = query.retention_ms {
            db.set_collection_default_ttl_ms(name, ttl_ms);
        }
        db.save_collection_contract(timeseries_collection_contract(query))
            .map_err(int_err)?;
        save_ts_meta(&st, query)?;
        let (tc, iv_ns, ttl_ns) = match &query.hypertable {
            Some(ht) => (
                ht.time_column.as_str(),
                ht.chunk_interval_ns,
                ht.default_ttl_ns,
            ),
            None => (
                "timestamp",
                DEFAULT_TIMESERIES_CHUNK_INTERVAL_NS,
                query.retention_ms.map(|ms| ms.saturating_mul(1_000_000)),
            ),
        };
        let mut spec = HypertableSpec::new(name.clone(), tc, iv_ns).with_complete_chunks();
        if let Some(ttl) = ttl_ns {
            spec = spec.with_ttl_ns(ttl);
        }
        db.hypertables().register(spec);
        self.invalidate_result_cache();
        db.persist_metadata().map_err(int_err)?;
        let cols = query.hypertable.as_ref().map_or_else(
            || vec!["metric".into(), "value".into()],
            |ht| vec![ht.time_column.clone()],
        );
        self.schema_vocabulary_apply(DdlEvent::CreateCollection {
            collection: name.clone(),
            columns: cols,
            type_tags: Vec::new(),
            description: None,
        });
        let noun = if query.hypertable.is_some() {
            "hypertable"
        } else {
            "timeseries"
        };
        let mut msg = format!("{noun} '{name}' created");
        if let Some(r) = query.retention_ms {
            msg.push_str(&format!(" (retention={r}ms)"));
        }
        if let Some(c) = query.chunk_size {
            msg.push_str(&format!(" (chunk_size={c})"));
        }
        let n = query.downsample_policies.len();
        if n > 0 {
            msg.push_str(&format!(" (downsample_policies={n})"));
        }
        Ok(ok_msg(raw_query, &msg, "create"))
    }
    pub fn execute_drop_timeseries(
        &self,
        raw_query: &str,
        query: &DropTimeSeriesQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Drop)?;
        let name = &query.name;
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let db = self.inner.db.snapshot();
        let st = db.store();
        self.vcs_reject_destructive_ddl(name)?;
        crate::bail_if!(
            super::impl_ddl::is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        if st.get_collection(name).is_none() {
            crate::bail_if!(!query.if_exists, NotFound, "timeseries '{name}' not found");
            return Ok(ok_msg(
                raw_query,
                &format!("timeseries '{name}' does not exist"),
                "drop",
            ));
        }
        let actual = super::ddl::polymorphic_resolver::resolve(name, &db)?;
        if actual != CollectionModel::TIME_SERIES && actual != CollectionModel::TABLE {
            super::ddl::polymorphic_resolver::ensure_model_match(
                CollectionModel::TIME_SERIES,
                actual,
            )?;
        }
        self.publish_collection_drop(name)?;
        self.clear_sealed_timeseries(name)?;
        let _ = db.hypertables().unregister(name);
        st.drop_collection(name).map_err(int_err)?;
        db.clear_collection_default_ttl_ms(name);
        db.remove_collection_contract(name).map_err(int_err)?;
        remove_timeseries_records(&st, name);
        self.invalidate_result_cache();
        db.persist_metadata().map_err(int_err)?;
        self.schema_vocabulary_apply(DdlEvent::DropCollection {
            collection: name.clone(),
        });
        Ok(ok_msg(
            raw_query,
            &format!("timeseries '{name}' dropped"),
            "drop",
        ))
    }
    pub fn seal_hypertable_chunks(&self, col: &str) -> RedDBResult<usize> {
        self.seal_chunks_inner(col, usize::MAX, true)
            .map(|o| o.columnar)
    }
    pub(super) fn forget_dropped_hypertables(&self) {
        let db = self.db();
        let hts = db.hypertables();
        for name in hts.names() {
            let dropped = match db.collection_contract_arc(&name) {
                None => db.store().get_collection(&name).is_none(),
                Some(c) => {
                    c.origin == crate::physical::ContractOrigin::Explicit
                        && c.declared_model == CollectionModel::TABLE
                        && c.table_def.is_some()
                        && c.version == 1
                        && c.updated_at_unix_ms == c.created_at_unix_ms
                }
            };
            if dropped {
                hts.unregister(&name);
            }
        }
    }
    pub(crate) fn seal_hypertable_chunks_for_checkpoint(&self, max: usize) -> RedDBResult<usize> {
        let (mut rem, mut sealed) = (max, 0usize);
        for col in self.inner.db.snapshot().hypertables().names() {
            if rem == 0 {
                break;
            }
            let out = self.seal_chunks_inner(&col, rem, false)?;
            rem = rem.saturating_sub(out.chunks);
            sealed += out.chunks;
        }
        Ok(sealed)
    }
    fn seal_chunks_inner(&self, col: &str, max: usize, tail: bool) -> Res<SealOut> {
        if max == 0 || self.vcs_is_versioned(col)? {
            return Ok(SealOut::default());
        }
        let snap = self.inner.db.snapshot();
        let an = snap
            .collection_contract(col)
            .and_then(|c| c.analytical_storage.clone());
        let db = self.db();
        let reg = db.hypertables();
        let st = snap.store();
        let (Some(spec), Some(mgr)) = (reg.get(col), st.get_collection(col)) else {
            return Ok(SealOut::default());
        };
        let (tc, chunks) = (spec.time_column.clone(), reg.show_chunks(col));
        let tail_start = (!tail)
            .then(|| chunks.iter().map(|m| m.id.start_ns).max())
            .flatten();
        let disjoint = chunks_disjoint(&chunks);
        let col_on = an.as_ref().is_some_and(|c| c.columnar);
        let all_open = chunks
            .iter()
            .all(|m| !m.sealed && m.ttl_override_ns.is_none() && Some(m.id.start_ns) != tail_start);
        let mut proof =
            (col_on && !mgr.has_backing() && chunks.len() <= max && disjoint && all_open)
                .then(|| base_projection(&mgr, None, tc.clone(), chunks.len()));
        let (mut sum, mut out, mut changed, mut pages) = (
            ExactSumBound::new(),
            SealOut::default(),
            false,
            st.block_pages(),
        );
        let mut pending: Vec<_> = chunks
            .into_iter()
            .filter(|m| !m.sealed && Some(m.id.start_ns) != tail_start)
            .collect();
        while !pending.is_empty() && out.chunks < max {
            let size = if disjoint {
                pending.len().min(max - out.chunks)
            } else {
                1
            };
            let batch: Vec<_> = pending.drain(..size).collect();
            let (built, reads) = build_time_blocks(
                &mgr,
                &tc,
                &batch,
                TIME_BLOCK_BUFFER_POINTS,
                |row| {
                    if !is_sql_time_row(row, &tc) {
                        proof = None;
                    }
                    if let Some(p) = &mut proof {
                        p.rows += 1;
                        p.sum_exact &= row.get_field("value").is_some_and(|v| sum.include(v));
                    }
                },
                |meta, points| {
                    if col_on && points.len() < self.inner.columnar_projection_size_floor_rows {
                        return Ok(None);
                    }
                    let mut chunk = build_ts_chunk(col, &points);
                    let routed =
                        chunk::seal_chunk_with_config(&mut chunk, an.as_ref(), meta.id.start_ns, 0)
                            .map_err(|e| crate::err!(Internal, "columnar seal failed: {e:?}"))?;
                    Ok(Some((
                        routed,
                        col_on.then(|| infer_clock_proof(&chunk, reg)).flatten(),
                    )))
                },
            )?;
            if reads > 1 {
                proof = None;
            }
            let mut locs = Vec::new().into_iter();
            if let Some(p) = &mut pages {
                let bs: Vec<_> = built
                    .iter()
                    .flatten()
                    .filter_map(|(r, _)| match r {
                        SealedChunkStorage::Columnar(b) => Some(b.as_slice()),
                        SealedChunkStorage::Row => None,
                    })
                    .collect();
                locs = p.write(&bs, &[])?.into_iter();
                p.offer();
            }
            for (meta, block) in batch.iter().zip(built) {
                let Some((routed, cp)) = block else {
                    proof = None;
                    continue;
                };
                match routed {
                    SealedChunkStorage::Columnar(bytes) => {
                        let page = locs.next().unwrap_or_else(|| {
                            let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                            crate::storage::engine::PageLocation::new(0, 0, len)
                        });
                        let blk = Arc::new(SealedColumnBlock::new(bytes, cp));
                        if let Some(p) = &mut proof {
                            p.blocks.push(Arc::downgrade(&blk));
                        }
                        reg.seal_shared_block(&meta.id, page, blk);
                        out.columnar += 1;
                    }
                    SealedChunkStorage::Row => {
                        reg.seal_chunk(&meta.id);
                    }
                }
                out.chunks += 1;
                changed = true;
            }
        }
        if let Some(mut p) = proof {
            p.value_types = Some(sum.types());
            if p.rows > 0
                && p.rows == mgr.count() as u64
                && p.revisions == mgr.checkpoint_revisions()
            {
                reg.publish_sql_projection(col, p);
                hypertable_block_cache::note_projection_rebuild();
            }
        }
        if changed {
            let persist = || self.inner.db.snapshot().persist_metadata().map_err(int_err);
            match pages {
                Some(p) => p.publish(persist)?,
                None => persist()?,
            }
        }
        Ok(out)
    }
    pub(super) fn revalidate_sealed_projections(&self, phase: ProjectionRefresh) -> bool {
        #[cfg(test)]
        REVALIDATE_SEALED_PROJECTIONS_CALLS.with(|c| c.set(c.get().saturating_add(1)));
        let (mut changed, db) = (false, self.db());
        let reg = db.hypertables();
        for spec in reg.list() {
            let name = &spec.name;
            let (Some(c), Some(mgr)) = (
                db.collection_contract_arc(name),
                db.store().get_collection(name),
            ) else {
                continue;
            };
            if spec.default_ttl_ns.is_some()
                || !c.append_only
                || !c.analytical_storage.as_ref().is_some_and(|a| a.columnar)
            {
                continue;
            }
            let backing = mgr.has_backing().then(|| mgr.backing_revision());
            if reg.sql_projection(name).is_some_and(|p| {
                p.source.ptr_eq(&Arc::downgrade(&mgr))
                    && p.backing_revision == backing
                    && p.revisions == mgr.checkpoint_revisions()
            }) {
                hypertable_block_cache::note_projection_hit();
                continue;
            }
            let chunks = reg.show_chunks(name);
            let has_sealed_columnar = chunks.iter().any(is_sealed_col);
            let reopen_history =
                matches!(phase, ProjectionRefresh::Reopen) && backing.is_some() && chunks.len() > 1;
            if chunks.is_empty()
                || (!has_sealed_columnar && !reopen_history)
                || chunks.iter().any(|c| c.ttl_override_ns.is_some())
                || !chunks_disjoint(&chunks)
                || self.vcs_is_versioned(name).unwrap_or(true)
            {
                continue;
            }
            if let Some((proof, seal)) =
                verified_projection(self, reg, &spec, &chunks, &mgr, &c, phase)
            {
                if let Some(seal) = seal {
                    reg.remember_projection_seal(name, seal);
                    changed = true;
                }
                reg.publish_sql_projection(name, proof);
            }
        }
        changed
    }
    pub(super) fn find_wanted_value_types(&self, stopped: &AtomicBool) {
        let db = self.db();
        let reg = db.hypertables();
        let mut found = false;
        for name in reg.take_wanted_value_types() {
            let Some(proj) = reg
                .sql_projection(&name)
                .filter(|p| p.value_types.is_none())
            else {
                continue;
            };
            if let Some(types) = self.sealed_value_types(&name, &proj, stopped) {
                if reg.remember_value_types(&name, &proj, types) {
                    found = true;
                    self.invalidate_result_cache_for_table(&name);
                }
            }
        }
        if found && self.check_write(WriteKind::Maintenance).is_ok() {
            if let Err(error) = db.persist_metadata() {
                tracing::warn!(%error, "saving the value types of a hypertable failed");
            }
        }
    }
    fn sealed_value_types(&self, name: &str, p: &SqlProjection, stop: &AtomicBool) -> Option<Svt> {
        let st = self.db().store();
        let mgr = st.get_collection(name)?;
        let rows = {
            let _pub = st.vault_publication_lock.lock();
            if !p.source.ptr_eq(&Arc::downgrade(&mgr))
                || p.backing_revision != Some(mgr.backing_revision())
                || mgr.clean_backing_cut().is_none()
            {
                return None;
            }
            mgr.try_paged_physical_cursor().ok()??
        };
        let (mut sum, mut read) = (ExactSumBound::new(), 0u64);
        for row in rows {
            if read.is_multiple_of(1024) && stop.load(std::sync::atomic::Ordering::Acquire) {
                return None;
            }
            sum.include_type(row.ok()?.0.data.as_row()?.get_field("value")?);
            read += 1;
        }
        (read == p.rows).then(|| sum.types())
    }
    pub(crate) fn hypertable_metrics_counters(&self) -> (u64, u64, u64, u64) {
        let s = hypertable_block_cache::telemetry_snapshot();
        (
            s.zone_blocks_total(),
            s.zone_blocks_candidate_total(),
            s.projection_hits,
            s.projection_rebuilds,
        )
    }
    pub fn columnar_chunk_count(&self, col: &str) -> usize {
        self.inner
            .db
            .snapshot()
            .hypertables()
            .show_chunks(col)
            .iter()
            .filter(|m| m.columnar_page.is_some())
            .count()
    }
    fn columnar_chunk_bytes(&self, col: &str, start_ns: u64) -> Option<Vec<u8>> {
        if self.vcs_is_versioned(col).ok()? {
            return None;
        }
        let id = ChunkId {
            hypertable: col.into(),
            start_ns,
        };
        self.inner.db.snapshot().hypertables().columnar_block(&id)
    }
    pub fn columnar_chunk_points(
        &self,
        col: &str,
        chunk: u64,
        s: u64,
        e: u64,
    ) -> Option<Vec<(u64, f64)>> {
        let scan = self.columnar_chunk_range_scan(col, chunk, s, e)?;
        Some(
            scan.points
                .iter()
                .map(|p| (p.timestamp_ns, p.value))
                .collect(),
        )
    }
    pub fn columnar_chunk_range_scan(
        &self,
        col: &str,
        chunk: u64,
        s: u64,
        e: u64,
    ) -> Option<PrunedColumnScan> {
        let bytes = self.columnar_chunk_bytes(col, chunk)?;
        chunk::query_column_block_range(&bytes, s, e).ok()
    }
    pub fn columnar_chunk_value_eq_scan(
        &self,
        c: &str,
        ch: u64,
        v: f64,
    ) -> Option<PrunedColumnScan> {
        let bytes = self.columnar_chunk_bytes(c, ch)?;
        chunk::query_column_block_value_eq(&bytes, v).ok()
    }
    pub fn read_bridge_points(&self, col: &str, s: u64, e: u64) -> RedDBResult<Vec<(u64, f64)>> {
        use crate::storage::unified::column_block::{
            peek_column_block_version, COLUMN_BLOCK_VERSION_V1,
        };
        let db = self.db();
        let reg = db.hypertables();
        let spec = reg.get(col);
        if self.vcs_is_versioned(col)? {
            let mut pts: Vec<_> = self
                .scan_collection(col, None, usize::MAX)?
                .items
                .into_iter()
                .filter_map(|e| match e.data {
                    EntityData::TimeSeries(p) => Some((p.timestamp_ns, p.value)),
                    EntityData::Row(r) => Some((
                        r.get_field(&spec.as_ref()?.time_column)
                            .and_then(field_as_u64)?,
                        r.get_field("value").and_then(field_as_f64).unwrap_or(0.0),
                    )),
                    _ => None,
                })
                .filter(|&(ts, _)| (s..=e).contains(&ts))
                .collect();
            pts.sort_by_key(|p| p.0);
            return Ok(pts);
        }
        let Some(spec) = spec else {
            return Ok(Vec::new());
        };
        let st = self.inner.db.snapshot().store();
        let mut out = Vec::new();
        for meta in reg.show_chunks(col) {
            if meta.max_ts_ns < s || meta.min_ts_ns > e {
                continue;
            }
            match meta.format() {
                ChunkFormat::ColumnarV1 => {
                    let Some(bytes) = reg.columnar_block(&meta.id) else {
                        continue;
                    };
                    let err = match peek_column_block_version(&bytes) {
                        Some(COLUMN_BLOCK_VERSION_V1) => None,
                        Some(v) => Some(format!("carries unsupported columnar format version {v}")),
                        None => Some("is flagged columnar but its block is not RDCC".into()),
                    };
                    if let Some(msg) = err {
                        let (ht, st_ns) = (&meta.id.hypertable, meta.id.start_ns);
                        crate::bail!(Internal, "chunk {ht} @ {st_ns} {msg}");
                    }
                    let scan = chunk::query_column_block_range(&bytes, s, e).map_err(|err| {
                        crate::err!(Internal, "columnar read-bridge decode failed: {err:?}")
                    })?;
                    out.extend(scan.points.iter().map(|p| (p.timestamp_ns, p.value)));
                }
                ChunkFormat::Row => {
                    let Some(mgr) = st.get_collection(col) else {
                        continue;
                    };
                    let pts = materialize_row_points(
                        &mgr,
                        &spec.time_column,
                        meta.id.start_ns,
                        meta.end_ns_exclusive,
                    )?;
                    out.extend(pts.into_iter().filter(|&(ts, _)| (s..=e).contains(&ts)));
                }
            }
        }
        out.sort_by_key(|p| p.0);
        Ok(out)
    }
}

fn table_row_entity<const N: usize>(col: &str, pairs: [(&str, Value); N]) -> Ue {
    let fields = pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    Ue::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from(col),
            row_id: 0,
        },
        EntityData::Row(RowData {
            named: Some(Box::new(fields)),
            ..Default::default()
        }),
    )
}

fn check_ceiling(col: &str, n: usize, max: usize) -> Res {
    crate::bail_if!(
        n >= max,
        Query,
        "timeseries collection '{col}' has reached its distinct series ceiling of {max}"
    );
    Ok(())
}

fn insert_series_row(st: &Store, col: &str, id: u64, m: &str, ct: &str) -> Res {
    let e = table_row_entity(
        TS_SERIES,
        [
            ("collection", Value::text(col)),
            ("series_id", Value::UnsignedInteger(id)),
            ("metric", Value::text(m)),
            ("canonical_tags", Value::text(ct)),
            ("tags", Value::Json(ct.as_bytes().to_vec())),
        ],
    );
    st.insert_auto(TS_SERIES, e).map_err(int_err)?;
    Ok(())
}

fn append_tag_series_id(st: &Store, mgr: &Mgr, e: &mut Ue, id: u64) -> Res {
    let EntityData::Row(row) = &mut e.data else {
        return Ok(());
    };
    let mut ids = row
        .get_field("series_ids")
        .map(series_ids_from_value)
        .unwrap_or_default();
    if !ids.contains(&id) {
        ids.push(id);
        ids.sort_unstable();
        if let Some(named) = &mut row.named {
            named.insert("series_ids".into(), series_ids_value(&ids));
        }
        mgr.update(e.clone()).map_err(int_err)?;
        st.persist_entity_refs_to_pager_wal_only(TS_TAG_IDX, &[&*e])
            .map_err(int_err)?;
    }
    Ok(())
}

fn new_tag_index_entity(col: &str, k: &str, v: &str, id: u64) -> Ue {
    table_row_entity(
        TS_TAG_IDX,
        [
            ("collection", Value::text(col)),
            ("tag_key", Value::text(k)),
            ("tag_value", Value::text(v)),
            ("series_ids", series_ids_value(&[id])),
        ],
    )
}

fn for_each_series_row(mgr: &Mgr, col: &str, mut f: impl FnMut(&RowData) -> bool) -> Res {
    mgr.try_for_each_entity(usize::MAX, |e| match e.data.as_row() {
        Some(r) if row_text(r, "collection") == Some(col) => f(r),
        _ => true,
    })
    .map_err(int_err)
}

fn catalog_rows(mgr: &Mgr, pred: impl Fn(&Ue) -> bool) -> Res<Vec<Ue>> {
    let mut rows = Vec::new();
    mgr.try_for_each_entity(usize::MAX, |e| {
        if pred(e) {
            rows.push(e.clone());
        }
        true
    })
    .map_err(int_err)?;
    Ok(rows)
}

#[derive(Default)]
pub(crate) struct TimeseriesBatchInterner {
    collections: HashMap<String, CollectionSeriesCache>,
    tag_index: Option<HashMap<(String, String, String), Ue>>,
}

struct CollectionSeriesCache {
    inner: CachedSeriesCollection,
    ceiling: Option<usize>,
}

impl TimeseriesBatchInterner {
    pub(crate) fn intern(
        &mut self,
        st: &UnifiedStore,
        col: &str,
        m: &str,
        tags: &HashMap<String, String>,
    ) -> RedDBResult<u64> {
        let canonical = canonical_timeseries_tags(tags);
        let _pub = st.vault_publication_lock.lock();
        if !self.collections.contains_key(col) {
            let mgr = st.get_or_create_collection(TS_SERIES);
            let mut inner = CachedSeriesCollection::default();
            for_each_series_row(&mgr, col, |r| {
                inner.record_row(r);
                true
            })?;
            self.collections.insert(
                col.into(),
                CollectionSeriesCache {
                    inner,
                    ceiling: None,
                },
            );
        }
        let cache = self.collections.get_mut(col).unwrap();
        if let Some(id) = cache.inner.lookup(m, &canonical) {
            return Ok(id);
        }
        let ceiling = *cache.ceiling.get_or_insert_with(|| max_series_for(st, col));
        check_ceiling(col, cache.inner.count, ceiling)?;
        let id = cache.inner.next_id;
        insert_series_row(st, col, id, m, &canonical)?;
        cache.inner.insert_new(m, canonical, id);
        if !tags.is_empty() {
            self.maintain_tag_index(st, col, id, tags)?;
        }
        Ok(id)
    }
    fn maintain_tag_index(&mut self, st: &Store, col: &str, id: u64, tags: &Tags) -> Res {
        let mgr = st.get_or_create_collection(TS_TAG_IDX);
        let idx = match &mut self.tag_index {
            Some(idx) => idx,
            slot @ None => {
                let mut loaded = HashMap::new();
                mgr.try_for_each_entity(usize::MAX, |e| {
                    if let Some((c, k, v)) = e.data.as_row().and_then(|r| {
                        Some((
                            row_text(r, "collection")?,
                            row_text(r, "tag_key")?,
                            row_text(r, "tag_value")?,
                        ))
                    }) {
                        loaded
                            .entry((c.into(), k.into(), v.into()))
                            .or_insert_with(|| e.clone());
                    }
                    true
                })
                .map_err(int_err)?;
                slot.insert(loaded)
            }
        };
        for (k, v) in tags {
            let key = (col.into(), k.clone(), v.clone());
            if let Some(e) = idx.get_mut(&key) {
                append_tag_series_id(st, &mgr, e, id)?;
                continue;
            }
            let mut e = new_tag_index_entity(col, k, v, id);
            e.id = st.insert_auto(TS_TAG_IDX, e.clone()).map_err(int_err)?;
            idx.insert(key, e);
        }
        Ok(())
    }
}

pub(crate) struct TimeseriesSeriesCache {
    generation: Arc<()>,
    stamp: Stamp,
    collections: HashMap<String, CachedSeriesCollection>,
}

#[derive(Default)]
struct CachedSeriesCollection {
    by_metric: HashMap<String, HashMap<String, u64>>,
    next_id: u64,
    count: usize,
}

impl CachedSeriesCollection {
    fn lookup(&self, metric: &str, canonical: &str) -> Option<u64> {
        self.by_metric.get(metric)?.get(canonical).copied()
    }
    fn record_row(&mut self, row: &RowData) {
        self.count += 1;
        if let Some(id) = row_u64(row, "series_id") {
            self.next_id = self.next_id.max(id.saturating_add(1));
            if let (Some(m), Some(ct)) = (row_text(row, "metric"), row_text(row, "canonical_tags"))
            {
                self.by_metric
                    .entry(m.into())
                    .or_default()
                    .entry(ct.into())
                    .or_insert(id);
            }
        }
    }
    fn insert_new(&mut self, metric: &str, canonical: String, id: u64) {
        self.next_id = self.next_id.max(id.saturating_add(1));
        self.count += 1;
        self.by_metric
            .entry(metric.into())
            .or_default()
            .insert(canonical, id);
    }
}

fn rebuild_series_cache(mgr: &Arc<Mgr>, stamp: Stamp) -> Res<TimeseriesSeriesCache> {
    let mut collections: HashMap<String, CachedSeriesCollection> = HashMap::new();
    mgr.try_for_each_entity(usize::MAX, |e| {
        if let Some(r) = e.data.as_row() {
            if let Some(col) = row_text(r, "collection") {
                collections.entry(col.into()).or_default().record_row(r);
            }
        }
        true
    })
    .map_err(int_err)?;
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
            .find(|(n, _)| n.eq_ignore_ascii_case("tags"));
        let bytes = match input.map(|(_, v)| v) {
            Some(Value::Json(b)) if b.len() <= Self::KEY_BYTES_MAX => b,
            Some(Value::Text(t)) if t.len() <= Self::KEY_BYTES_MAX => t.as_bytes().to_vec(),
            None | Some(Value::Null) => b"{}".to_vec(),
            _ => return Ok(None),
        };
        let full = self.by_input.len() >= TAG_SETS_MAX;
        match self.by_input.entry(bytes) {
            Entry::Occupied(e) => Ok(Some(e.into_mut())),
            Entry::Vacant(_) if full => Ok(None),
            Entry::Vacant(e) => {
                let tags = super::impl_dml_support::parse_timeseries_tags_json(e.key())?;
                let key = TimeseriesInsertKey {
                    canonical: canonical_timeseries_tags(&tags),
                    series: None,
                };
                Ok(Some(e.insert(PreparedTimeseriesTags { tags, key })))
            }
        }
    }
}

impl TimeseriesSeriesCache {
    fn remember_series(&self, key: Option<&mut TimeseriesInsertKey>, col: &str, m: &str, id: u64) {
        if let Some(k) =
            key.filter(|_| m.len().max(col.len()) <= TimeseriesInsertBatch::KEY_BYTES_MAX)
        {
            k.series = Some(ResolvedSeries {
                generation: Arc::clone(&self.generation),
                collection: col.to_owned(),
                metric: m.to_owned(),
                id,
            });
        }
    }
}

pub(crate) fn intern_timeseries_series(
    st: &UnifiedStore,
    col: &str,
    m: &str,
    tags: &HashMap<String, String>,
) -> RedDBResult<u64> {
    intern_timeseries_insert(st, col, m, tags, None)
}

pub(super) fn intern_timeseries_insert(
    st: &UnifiedStore,
    col: &str,
    m: &str,
    tags: &HashMap<String, String>,
    key: Option<&mut TimeseriesInsertKey>,
) -> RedDBResult<u64> {
    let encoded;
    let canonical = match &key {
        Some(k) => k.canonical.as_str(),
        None => {
            encoded = canonical_timeseries_tags(tags);
            &encoded
        }
    };
    if let Some(mgr) = st.get_collection(TS_SERIES) {
        let stamp = Store::collection_stamp(&mgr);
        if let Some(c) = st
            .timeseries_series_cache
            .read()
            .as_ref()
            .filter(|c| c.stamp == stamp)
        {
            if let Some(s) = key.as_ref().and_then(|k| k.series.as_ref()) {
                if Arc::ptr_eq(&s.generation, &c.generation) && s.collection == col && s.metric == m
                {
                    #[cfg(test)]
                    INSERT_SERIES_HITS.with(|h| h.set(h.get() + 1));
                    return Ok(s.id);
                }
            }
            if let Some(id) = c
                .collections
                .get(col)
                .and_then(|cc| cc.lookup(m, canonical))
            {
                c.remember_series(key, col, m, id);
                return Ok(id);
            }
        }
    }
    let mgr = st.get_or_create_collection(TS_SERIES);
    let _pub = st.vault_publication_lock.lock();
    let stamp = Store::collection_stamp(&mgr);
    let (series_id, count) = {
        let mut guard = st.timeseries_series_cache.write();
        if guard.as_ref().is_none_or(|c| c.stamp != stamp) {
            *guard = Some(rebuild_series_cache(&mgr, stamp)?);
        }
        let cache = guard.as_ref().unwrap();
        if let Some(cc) = cache.collections.get(col) {
            if let Some(id) = cc.lookup(m, canonical) {
                cache.remember_series(key, col, m, id);
                return Ok(id);
            }
            (cc.next_id, cc.count)
        } else {
            (0, 0)
        }
    };
    check_ceiling(col, count, max_series_for(st, col))?;
    insert_series_row(st, col, series_id, m, canonical)?;
    maintain_tag_index_rows(st, col, series_id, tags)?;
    let post_stamp = Store::collection_stamp(&mgr);
    if let Some(c) = st.timeseries_series_cache.write().as_mut() {
        c.collections
            .entry(col.into())
            .or_default()
            .insert_new(m, canonical.into(), series_id);
        c.stamp = post_stamp;
        c.remember_series(key, col, m, series_id);
    }
    Ok(series_id)
}

pub(crate) fn timeseries_tag_index_series_candidates(
    st: &UnifiedStore,
    col: &str,
    filter: &Filter,
) -> Option<HashSet<u64>> {
    let rec = |f| timeseries_tag_index_series_candidates(st, col, f);
    match filter {
        Filter::Compare {
            field,
            op: CompareOp::Eq,
            value,
        } => lookup_tag_index(
            st,
            col,
            timeseries_tag_field(field)?,
            &value_to_tag_index_texts(value)?,
        ),
        Filter::In { field, values } => {
            let key = timeseries_tag_field(field)?;
            let vs: Vec<_> = values
                .iter()
                .map(value_to_tag_index_texts)
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect();
            lookup_tag_index(st, col, key, &vs)
        }
        Filter::And(l, r) => match (rec(l), rec(r)) {
            (Some(a), Some(b)) => Some(a.intersection(&b).copied().collect()),
            (Some(c), None) | (None, Some(c)) => Some(c),
            (None, None) => None,
        },
        Filter::Or(l, r) => {
            let mut a = rec(l)?;
            a.extend(rec(r)?);
            Some(a)
        }
        _ => None,
    }
}

pub(crate) fn strip_indexed_timeseries_tag_filter(filter: &Filter) -> Option<Filter> {
    let rec = strip_indexed_timeseries_tag_filter;
    match filter {
        Filter::Compare {
            field,
            op: CompareOp::Eq,
            value,
        } if timeseries_tag_field(field).is_some() && value_to_tag_index_texts(value).is_some() => {
            None
        }
        Filter::In { field, values }
            if timeseries_tag_field(field).is_some()
                && values.iter().all(|v| value_to_tag_index_texts(v).is_some()) =>
        {
            None
        }
        Filter::And(l, r) => match (rec(l), rec(r)) {
            (Some(a), Some(b)) => Some(Filter::And(Box::new(a), Box::new(b))),
            (Some(f), None) | (None, Some(f)) => Some(f),
            (None, None) => None,
        },
        _ => Some(filter.clone()),
    }
}

fn maintain_tag_index_rows(st: &Store, col: &str, id: u64, tags: &Tags) -> Res {
    let mgr = st.get_or_create_collection(TS_TAG_IDX);
    for (k, v) in tags {
        if let Some(mut e) = catalog_rows(&mgr, |e| tag_index_row_matches(e, col, k, v))?
            .into_iter()
            .next()
        {
            append_tag_series_id(st, &mgr, &mut e, id)?;
            continue;
        }
        let e = new_tag_index_entity(col, k, v, id);
        st.insert_auto(TS_TAG_IDX, e).map_err(int_err)?;
    }
    Ok(())
}

pub(crate) struct TimeseriesTagCache {
    owner: std::sync::Weak<Mgr>,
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
    fn of(m: &Mgr) -> Self {
        Self {
            segments: m.checkpoint_revisions(),
            backing: m.backing_revision(),
            removed: m.backing_removed_count(),
            rows: m.count(),
            read_limit: m.backing_read_bytes_max(),
        }
    }
}

#[derive(Default)]
struct SeriesTags {
    by_id: HashMap<u64, Tags>,
    by_key: HashMap<String, HashMap<String, Vec<u64>>>,
}

fn cached_series_tags(st: &Store, col: &str) -> Option<Arc<SeriesTags>> {
    const MAX_SERIES: usize = 8192;
    const MAX_LABELS: usize = 16384;
    const MAX_BYTES: usize = 1024 * 1024;
    let mgr = st.get_collection(TS_SERIES)?;
    if mgr.count() > MAX_SERIES || col.len() > 1024 {
        return None;
    }
    let rev = SeriesRevision::of(&mgr);
    if rev.segments.len() > 1024 {
        return None;
    }
    if let Some(c) = st.timeseries_tag_cache.read().as_ref() {
        if c.owner.as_ptr() == Arc::as_ptr(&mgr) && c.revisions == rev && c.collection == col {
            return c.index.clone();
        }
    }
    let (mut idx, mut labels, mut bytes, mut complete) = (SeriesTags::default(), 0, 0, true);
    for_each_series_row(&mgr, col, |row| {
        let parsed = (|| {
            let (id, raw @ Value::Json(enc)) = (row_u64(row, "series_id")?, row.get_field("tags")?)
            else {
                return None;
            };
            if idx.by_id.len() >= MAX_SERIES
                || enc.len() > MAX_BYTES - bytes
                || idx.by_id.contains_key(&id)
            {
                return None;
            }
            bytes += enc.len();
            let tags = encoded_tags_from_value(raw)?;
            labels += tags.len();
            (labels <= MAX_LABELS).then_some((id, tags))
        })();
        let Some((id, tags)) = parsed else {
            complete = false;
            return false;
        };
        for (k, v) in &tags {
            idx.by_key
                .entry(k.clone())
                .or_default()
                .entry(v.clone())
                .or_default()
                .push(id);
        }
        idx.by_id.insert(id, tags);
        true
    })
    .ok()?;
    if rev != SeriesRevision::of(&mgr) || !Arc::ptr_eq(&mgr, &st.get_collection(TS_SERIES)?) {
        return None;
    }
    let index = complete.then(|| Arc::new(idx));
    *st.timeseries_tag_cache.write() = Some(TimeseriesTagCache {
        owner: Arc::downgrade(&mgr),
        collection: col.into(),
        revisions: rev,
        index: index.clone(),
    });
    index
}

fn lookup_tag_index(st: &Store, col: &str, k: &str, vs: &[String]) -> Option<HashSet<u64>> {
    let wanted: HashSet<&str> = vs.iter().map(String::as_str).collect();
    if let Some(index) = cached_series_tags(st, col) {
        return Some(index.by_key.get(k).map_or_else(HashSet::new, |vals| {
            wanted
                .into_iter()
                .filter_map(|v| vals.get(v))
                .flatten()
                .copied()
                .collect()
        }));
    }
    let mgr = st.get_collection(TS_SERIES)?;
    let (mut ids, mut complete) = (HashSet::new(), true);
    for_each_series_row(&mgr, col, |row| {
        let (Some(id), Some(tags)) = (
            row_u64(row, "series_id"),
            row.get_field("tags").and_then(encoded_tags_from_value),
        ) else {
            complete = false;
            return false;
        };
        if tags.get(k).is_some_and(|v| wanted.contains(v.as_str())) {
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
            Some(column)
        }
        FieldRef::TableColumn { column, .. } => {
            column.strip_prefix("tags.").filter(|k| !k.is_empty())
        }
        _ => None,
    }
}

fn value_to_tag_index_texts(value: &Value) -> Option<Vec<String>> {
    let Value::Text(v) = value else { return None };
    let mut out = vec![v.to_string()];
    let enc = encoded_json_tag_probe(&out[0]);
    if enc != out[0] {
        out.push(enc);
    }
    Some(out)
}

fn encoded_json_tag_probe(value: &str) -> String {
    format!(
        "{}{}",
        super::query_exec::TIMESERIES_TAG_JSON_PREFIX,
        crate::json::Value::String(value.into()).to_string_compact()
    )
}

fn tag_index_row_matches(e: &UnifiedEntity, col: &str, key: &str, val: &str) -> bool {
    e.data.as_row().is_some_and(|r| {
        row_text(r, "collection") == Some(col)
            && row_text(r, "tag_key") == Some(key)
            && row_text(r, "tag_value") == Some(val)
    })
}

fn series_ids_value(ids: &[u64]) -> Value {
    Value::Array(ids.iter().copied().map(Value::UnsignedInteger).collect())
}

fn nonneg_u64(v: &Value) -> Option<u64> {
    match v {
        Value::UnsignedInteger(n) => Some(*n),
        Value::Integer(n) if *n >= 0 => Some(*n as u64),
        _ => None,
    }
}

fn series_ids_from_value(value: &Value) -> Vec<u64> {
    match value {
        Value::Array(vals) => vals.iter().filter_map(nonneg_u64).collect(),
        _ => Vec::new(),
    }
}

pub(crate) fn hydrate_timeseries_entity_ref<'a>(
    store: &UnifiedStore,
    entity: &'a UnifiedEntity,
) -> Cow<'a, UnifiedEntity> {
    let EntityData::TimeSeries(point) = &entity.data else {
        return Cow::Borrowed(entity);
    };
    if !point.tags.is_empty() {
        return Cow::Borrowed(entity);
    }
    let Some(tags) = point
        .series_id
        .and_then(|id| kept_series_tags(store, entity.kind.collection(), id))
    else {
        return Cow::Borrowed(entity);
    };
    let mut hydrated = entity.clone();
    if let EntityData::TimeSeries(p) = &mut hydrated.data {
        p.tags = tags;
    }
    Cow::Owned(hydrated)
}

const KEPT_SERIES_MAX: usize = 4096;

pub(crate) fn kept_series_tags(
    store: &UnifiedStore,
    collection: &str,
    series_id: u64,
) -> Option<HashMap<String, String>> {
    if let Some(index) = cached_series_tags(store, collection) {
        return index.by_id.get(&series_id).cloned();
    }
    struct Kept {
        manager: std::sync::Weak<SegmentManager>,
        revisions: SeriesRevision,
        collection: String,
        tags: lru::LruCache<u64, HashMap<String, String>>,
    }
    thread_local! {
        static KEPT: std::cell::RefCell<Option<Kept>> = const { std::cell::RefCell::new(None) };
    }
    let mgr = store.get_collection(TS_SERIES)?;
    let rev = SeriesRevision::of(&mgr);
    let known = KEPT.with_borrow_mut(|kept| {
        if !kept.as_ref().is_some_and(|k| {
            k.manager.as_ptr() == Arc::as_ptr(&mgr)
                && k.revisions == rev
                && k.collection == collection
        }) {
            *kept = Some(Kept {
                manager: Arc::downgrade(&mgr),
                revisions: rev.clone(),
                collection: collection.into(),
                tags: lru::LruCache::new(std::num::NonZeroUsize::new(KEPT_SERIES_MAX)?),
            });
        }
        kept.as_mut()?.tags.get(&series_id).cloned()
    });
    if known.is_some() {
        return known;
    }
    let tags = resolve_timeseries_series_tags(store, collection, series_id)?;
    KEPT.with_borrow_mut(|k| {
        if let Some(k) = k {
            k.tags.put(series_id, tags.clone());
        }
    });
    Some(tags)
}

pub(crate) fn load_timeseries_series_tags_map(
    store: &UnifiedStore,
    collection: &str,
) -> RedDBResult<HashMap<u64, HashMap<String, String>>> {
    let mut map = HashMap::new();
    let Some(mgr) = store.get_collection(TS_SERIES) else {
        return Ok(map);
    };
    for_each_series_row(&mgr, collection, |row| {
        if let (Some(id), Some(tags)) = (
            row_u64(row, "series_id"),
            row.get_field("tags").and_then(encoded_tags_from_value),
        ) {
            map.entry(id).or_insert(tags);
        }
        true
    })?;
    Ok(map)
}

pub(crate) fn resolve_timeseries_series_tags(
    store: &UnifiedStore,
    collection: &str,
    series_id: u64,
) -> Option<HashMap<String, String>> {
    let mgr = store.get_collection(TS_SERIES)?;
    let mut found = None;
    for_each_series_row(&mgr, collection, |row| {
        if row_u64(row, "series_id") == Some(series_id) {
            if let Some(tags) = row.get_field("tags").and_then(encoded_tags_from_value) {
                found = Some(tags);
                return false;
            }
        }
        true
    })
    .ok()?;
    found
}

fn canonical_timeseries_tags(tags: &Tags) -> String {
    match encoded_timeseries_tags_value(tags) {
        Value::Json(bytes) => String::from_utf8(bytes).unwrap_or_default(),
        _ => "{}".to_string(),
    }
}

fn encoded_timeseries_tags_value(tags: &Tags) -> Value {
    let object = tags
        .iter()
        .map(|(k, v)| (k.clone(), crate::json::Value::String(v.clone())))
        .collect();
    Value::Json(crate::json::to_vec(&crate::json::Value::Object(object)).unwrap_or_default())
}

fn encoded_tags_from_value(value: &Value) -> Option<Tags> {
    let Value::Json(bytes) = value else {
        return None;
    };
    let crate::json::Value::Object(object) = crate::json::from_slice(bytes).ok()? else {
        return None;
    };
    Some(
        object
            .into_iter()
            .filter_map(|(k, v)| match v {
                crate::json::Value::String(s) => Some((k, s)),
                _ => None,
            })
            .collect(),
    )
}

fn row_text<'a>(row: &'a RowData, field: &str) -> Option<&'a str> {
    match row.get_field(field) {
        Some(Value::Text(value)) => Some(value.as_ref()),
        _ => None,
    }
}

fn row_u64(row: &RowData, field: &str) -> Option<u64> {
    row.get_field(field).and_then(nonneg_u64)
}

fn max_series_for(st: &Store, col: &str) -> usize {
    latest_usize_config(
        st,
        &format!("storage.time_series.collections.{col}.max_series"),
    )
    .or_else(|| latest_usize_config(st, TS_MAX_SERIES_CFG))
    .unwrap_or(DEF_MAX_SERIES)
}

fn latest_usize_config(st: &Store, key: &str) -> Option<usize> {
    let mgr = st.get_collection("red.config")?;
    let mut newest: Option<(u64, usize)> = None;
    mgr.for_each_entity(|e| {
        if let Some(row) = e.data.as_row() {
            if row_text(row, "key").is_some_and(|v| v.eq_ignore_ascii_case(key)) {
                if let Some(val) = row.get_field("value").and_then(value_as_usize) {
                    let id = e.id.raw();
                    if newest.is_none_or(|(best, _)| id >= best) {
                        newest = Some((id, val));
                    }
                }
            }
        }
        true
    });
    newest.map(|(_, value)| value)
}

fn value_as_usize(value: &Value) -> Option<usize> {
    let v = match value {
        Value::UnsignedInteger(v) => *v,
        Value::Integer(v) if *v >= 0 => *v as u64,
        Value::Float(v) if *v >= 0.0 => *v as u64,
        Value::Text(v) => v.trim().parse().ok()?,
        _ => return None,
    };
    usize::try_from(v).ok()
}

fn stored_point<'a>(e: &'a Ue, tc: &str) -> Option<(u64, Option<&'a RowData>, Option<f64>)> {
    match &e.data {
        EntityData::Row(r) => Some((
            r.get_field(tc).and_then(field_as_u64)?,
            Some(r),
            r.get_field("value").and_then(field_as_f64),
        )),
        EntityData::TimeSeries(p) => Some((p.timestamp_ns, None, Some(p.value))),
        _ => None,
    }
}

fn materialize_row_points(mgr: &Mgr, tc: &str, s: u64, e: u64) -> Res<Vec<(u64, f64)>> {
    let mut pts = Vec::new();
    mgr.try_for_each_entity(usize::MAX, |ent| {
        if let Some((ts, _, v)) = stored_point(ent, tc) {
            if (s..e).contains(&ts) {
                pts.push((ts, v.unwrap_or(0.0)));
            }
        }
        true
    })?;
    pts.sort_by_key(|p| p.0);
    Ok(pts)
}

enum TimeBlock<T> {
    Reading(Vec<(u64, f64)>),
    Built(T),
    NextRead,
}

fn build_time_blocks<T>(
    mgr: &Mgr,
    tc: &str,
    metas: &[ChunkMeta],
    buf_pts: usize,
    mut observe: impl FnMut(&RowData),
    mut build: impl FnMut(&ChunkMeta, Vec<(u64, f64)>) -> RedDBResult<T>,
) -> RedDBResult<(Vec<T>, usize)> {
    use TimeBlock as Tb;
    let mut build = |meta, mut pts: Vec<(u64, f64)>| {
        pts.sort_by_key(|p| p.0);
        build(meta, pts)
    };
    let mut blocks: Vec<_> = (0..metas.len()).map(|_| Tb::Reading(Vec::new())).collect();
    let mut reads = 0;
    loop {
        reads += 1;
        #[cfg(test)]
        TIME_BLOCK_READS.with(|c| c.set(c.get().saturating_add(1)));
        let (mut waiting, mut limit, mut failed) = (0, buf_pts, None);
        mgr.try_for_each_entity(usize::MAX, |e| {
            let Some((ts, row, val)) = stored_point(e, tc) else {
                return true;
            };
            let Some(i) = metas
                .partition_point(|m| m.id.start_ns <= ts)
                .checked_sub(1)
            else {
                return true;
            };
            let meta = &metas[i];
            if ts >= meta.end_ns_exclusive {
                return true;
            }
            let pts = match &mut blocks[i] {
                Tb::Reading(p) => p,
                Tb::Built(_) if reads > 1 => return true,
                b => {
                    *b = Tb::NextRead;
                    return true;
                }
            };
            if let Some(r) = row {
                observe(r);
            }
            pts.push((ts, val.unwrap_or(0.0)));
            waiting += 1;
            if reads == 1 && pts.len() as u64 == meta.row_count {
                waiting -= pts.len();
                match build(meta, std::mem::take(pts)) {
                    Ok(blk) => blocks[i] = Tb::Built(blk),
                    Err(err) => {
                        failed = Some(err);
                        return false;
                    }
                }
            } else if waiting > limit {
                let mut open = blocks.iter_mut().filter_map(|b| match b {
                    Tb::Reading(p) if !p.is_empty() => Some((p.len(), b)),
                    _ => None,
                });
                open.next();
                match open.next_back() {
                    Some((n, b)) => {
                        *b = Tb::NextRead;
                        waiting -= n;
                    }
                    None => limit = waiting.saturating_mul(2),
                }
            }
            true
        })?;
        if let Some(err) = failed {
            return Err(err);
        }
        let mut done = true;
        for (meta, b) in metas.iter().zip(&mut blocks) {
            match b {
                Tb::Reading(p) => *b = Tb::Built(build(meta, std::mem::take(p))?),
                Tb::Built(_) => {}
                Tb::NextRead => {
                    *b = Tb::Reading(Vec::new());
                    done = false;
                }
            }
        }
        if done {
            break;
        }
    }
    let built = blocks
        .into_iter()
        .filter_map(|b| match b {
            Tb::Built(b) => Some(b),
            _ => None,
        })
        .collect();
    Ok((built, reads))
}

fn projection_seal(
    img: (u32, [u8; 32]),
    spec: &Spec,
    sealed: &[&ChunkMeta],
    c: &CContract,
    p: &SqlProjection,
) -> Option<ProjectionSeal> {
    let mut h = blake3::Hasher::new_derive_key("RedDB paged SQL projection v1");
    h.update(&img.0.to_le_bytes());
    h.update(&img.1);
    fn u(h: &mut blake3::Hasher, v: &[u64]) {
        v.iter().for_each(|x| {
            h.update(&x.to_le_bytes());
        });
    }
    u(
        &mut h,
        &[u64::from(c.version), c.declared_columns.len() as u64],
    );
    let cols = c
        .declared_columns
        .iter()
        .flat_map(|c| [&c.name, &c.data_type]);
    for s in [&spec.name, &spec.time_column].into_iter().chain(cols) {
        u(&mut h, &[s.len() as u64]);
        h.update(s.as_bytes());
    }
    u(&mut h, &[spec.chunk_interval_ns, p.rows]);
    h.update(&[u8::from(p.sum_exact), u8::from(p.writer_range.is_some())]);
    if let Some((lo, hi)) = p.writer_range {
        u(&mut h, &[lo, hi]);
    }
    u(&mut h, &[sealed.len() as u64]);
    for (c, handle) in sealed.iter().zip(&p.blocks) {
        let blk = handle.upgrade()?;
        u(
            &mut h,
            &[c.id.start_ns, c.end_ns_exclusive, blk.bytes.len() as u64],
        );
        h.update(&blk.bytes);
    }
    u(&mut h, &[p.unsealed_windows.len() as u64]);
    for &(s, e) in &p.unsealed_windows {
        u(&mut h, &[s, e]);
    }
    Some(ProjectionSeal {
        digest: *h.finalize().as_bytes(),
        writer_range: p.writer_range,
        sum_exact: p.sum_exact,
        value_types: p.value_types,
    })
}

fn verified_projection(
    rt: &Rt,
    reg: &Reg,
    spec: &Spec,
    chunks: &[ChunkMeta],
    mgr: &Arc<Mgr>,
    c: &CContract,
    ph: ProjectionRefresh,
) -> Option<(SqlProjection, Option<ProjectionSeal>)> {
    let brev = mgr.has_backing().then(|| mgr.backing_revision());
    let pin = if let Some(revision) = brev {
        let Some(cut) = mgr.clean_backing_cut() else {
            if matches!(ph, ProjectionRefresh::Reopen) && mgr.backing_removed_count() == 0 {
                let (rows, image) = mgr
                    .try_with_pinned_backing(|view| {
                        Ok((view.total_entities(), view.source().sealed_primary_image()))
                    })
                    .ok()??;
                if rows < mgr.count() as u64 {
                    hypertable_block_cache::recover_time_bounds(
                        rt, spec, mgr, rows, revision, image?,
                    );
                }
            }
            return None;
        };
        Some(cut)
    } else {
        None
    };
    let (mut sealed, mut unsealed) = (Vec::with_capacity(chunks.len()), Vec::new());
    for ch in chunks {
        if is_sealed_col(ch) {
            sealed.push(ch);
        } else {
            unsealed.push((ch.id.start_ns, ch.end_ns_exclusive));
        }
    }
    if sealed.is_empty() {
        if let (ProjectionRefresh::Reopen, Some(revision), Some(image)) = (
            ph,
            brev,
            pin.as_ref().and_then(|cut| cut.sealed_primary_image()),
        ) {
            hypertable_block_cache::recover_time_bounds(
                rt,
                spec,
                mgr,
                mgr.count() as u64,
                revision,
                image,
            );
        }
        return None;
    }
    let mut proof = base_projection(mgr, brev, spec.time_column.clone(), sealed.len());
    proof.rows = mgr.count() as u64;
    proof.unsealed_windows = unsealed;
    let mut covered = 0u64;
    for ch in &sealed {
        let blk = reg.shared_block(&ch.id)?;
        let n = reddb_file::decode_column_block_frame(&blk.bytes)
            .ok()?
            .row_count;
        covered = covered.checked_add(n)?;
        proof.blocks.push(Arc::downgrade(&blk));
    }
    let exact = proof.unsealed_windows.is_empty();
    if covered == 0 || (exact && covered != proof.rows) || (!exact && covered > proof.rows) {
        return None;
    }
    let image = pin.as_ref().and_then(|cut| cut.sealed_primary_image());
    let current = |p: &SqlProjection| {
        mgr.checkpoint_revisions() == p.revisions
            && mgr.has_backing().then(|| mgr.backing_revision()) == brev
    };
    if let (Some(img), Some(saved)) = (image, reg.projection_seal(&spec.name)) {
        (proof.writer_range, proof.sum_exact, proof.value_types) =
            (saved.writer_range, saved.sum_exact, saved.value_types);
        if projection_seal(img, spec, &sealed, c, &proof)? == saved {
            return current(&proof).then(|| {
                hypertable_block_cache::note_projection_hit();
                (proof, None)
            });
        }
        (proof.writer_range, proof.sum_exact) = (None, true);
    }
    let Some(_scratch) = rt.try_reserve_query_buffer(mgr.count().saturating_mul(128)) else {
        if let (ProjectionRefresh::Reopen, Some(img)) = (ph, image) {
            hypertable_block_cache::recover_time_bounds(rt, spec, mgr, proof.rows, brev?, img);
        }
        return None;
    };
    #[cfg(test)]
    VERIFIED_PROJECTION_FULL_SCANS.with(|c| c.set(c.get().saturating_add(1)));
    hypertable_block_cache::note_projection_rebuild();
    let (mut sum, mut pts, mut visited) =
        (ExactSumBound::new(), Vec::with_capacity(mgr.count()), 0u64);
    let mut bounds =
        image.map(|_| hypertable_block_cache::HypertableFenceLearner::new(&spec.time_column));
    mgr.try_for_each_entity(usize::MAX, |e| {
        visited += 1;
        let Some(row) = e
            .data
            .as_row()
            .filter(|r| is_sql_time_row(r, &spec.time_column))
        else {
            return false;
        };
        let Some(ts) = row.get_field(&spec.time_column).and_then(field_as_u64) else {
            return false;
        };
        if visited > proof.rows
            || !matches!(e.kind, EntityKind::TableRow { .. })
            || e.branch_version().is_some()
            || !Mgr::scan_entity_visible(None, e)
        {
            return false;
        }
        record_writer(&mut proof.writer_range, e.xmin);
        let val = row.get_field("value");
        proof.sum_exact &= val.is_some_and(|v| sum.include(v));
        if let Some(b) = &mut bounds {
            b.observe_sql_row(e.id, ts as i64, e.xmin, e.xmax);
        }
        pts.push((ts, val.and_then(field_as_f64).unwrap_or_default()));
        true
    })
    .ok()?;
    reddb_engine::storage::scan_metrics::record_projection_rows(pts.len() as u64);
    if visited != proof.rows || pts.is_empty() || pts.len() as u64 != proof.rows {
        return None;
    }
    proof.value_types = Some(sum.types());
    pts.sort_by_key(|p| p.0);
    let (mut rem, mut idx) = (pts.as_slice(), 0usize);
    for meta in chunks {
        let n = rem.partition_point(|p| p.0 < meta.end_ns_exclusive);
        if n > 0 && rem[0].0 < meta.id.start_ns {
            return None;
        }
        if is_sealed_col(meta) {
            if n == 0 {
                return None;
            }
            let blk = proof.blocks.get(idx)?.upgrade()?;
            idx += 1;
            let mut expected = build_ts_chunk(&spec.name, &rem[..n]);
            if !expected
                .matches_columnar(meta.id.start_ns, 0, &blk.bytes)
                .ok()?
            {
                return None;
            }
            if blk.should_try_lazy_clock_proof()
                && ts_clock_count_enabled()
                && !reg.is_clock_proof_pressure_shed()
            {
                reg.install_block_clock_proof(&blk, infer_clock_proof(&expected, reg));
            }
        }
        rem = &rem[n..];
    }
    if !rem.is_empty() || idx != proof.blocks.len() || !current(&proof) {
        return None;
    }
    if let Some(fence) = bounds.and_then(|b| b.finish(proof.rows)) {
        mgr.try_with_pinned_backing(|v| {
            if Some(v.backing_revision()) == brev
                && v.total_entities() == proof.rows
                && v.source().sealed_primary_image() == image
            {
                hypertable_block_cache::cache_verified_fence(
                    &spec.name,
                    &spec.time_column,
                    v,
                    fence,
                );
            }
            Ok(())
        })
        .ok()?;
    }
    let seal = image.and_then(|id| projection_seal(id, spec, &sealed, c, &proof));
    Some((proof, seal))
}

fn field_as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) if *n >= 0 => Some(*n as u64),
        Value::UnsignedInteger(n) => Some(*n),
        _ => None,
    }
}

fn field_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(f) => Some(*f),
        Value::Integer(n) | Value::BigInt(n) => Some(*n as f64),
        Value::UnsignedInteger(n) => Some(*n as f64),
        _ => None,
    }
}

fn save_ts_meta(st: &Store, q: &CreateTimeSeriesQuery) -> Res {
    remove_rows_matching(st, TS_META, "series", &q.name);
    let _ = st.get_or_create_collection(TS_META);
    let pols = q
        .downsample_policies
        .iter()
        .cloned()
        .map(Value::text)
        .collect();
    let e = table_row_entity(
        TS_META,
        [
            ("kind", Value::text("timeseries_config")),
            ("series", Value::text(q.name.as_str())),
            (
                "retention_ms",
                q.retention_ms.map_or(Value::Null, Value::UnsignedInteger),
            ),
            (
                "chunk_size",
                q.chunk_size
                    .map_or(Value::Null, |v| Value::UnsignedInteger(v as u64)),
            ),
            ("downsample_policies", Value::Array(pols)),
        ],
    );
    st.insert_auto(TS_META, e).map_err(int_err)?;
    Ok(())
}

pub(super) fn remove_timeseries_records(store: &UnifiedStore, collection: &str) {
    remove_rows_matching(store, TS_META, "series", collection);
    remove_timeseries_series_dictionary(store, collection);
    remove_rows_matching(store, TS_TAG_IDX, "collection", collection);
}

fn remove_rows_matching(st: &Store, col: &str, field: &str, val: &str) {
    let Some(mgr) = st.get_collection(col) else {
        return;
    };
    for row in mgr.query_all(|e| {
        e.data
            .as_row()
            .is_some_and(|r| row_text(r, field) == Some(val))
    }) {
        let _ = st.delete(col, row.id);
    }
}

fn remove_timeseries_series_dictionary(st: &Store, col: &str) {
    remove_rows_matching(st, TS_SERIES, "collection", col);
    *st.timeseries_series_cache.write() = None;
}

fn timeseries_collection_contract(query: &CreateTimeSeriesQuery) -> CollectionContract {
    let now = current_unix_ms();
    let is_ht = query.hypertable.is_some();
    let time_key = query
        .hypertable
        .as_ref()
        .map_or("timestamp", |ht| ht.time_column.as_str());
    CollectionContract {
        name: query.name.clone(),
        declared_model: if is_ht {
            CollectionModel::TABLE
        } else {
            CollectionModel::TIME_SERIES
        },
        schema_mode: crate::catalog::SchemaMode::SemiStructured,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: query.retention_ms,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        append_only: true,
        session_key: (!is_ht).then(|| query.session_key.clone()).flatten(),
        session_gap_ms: (!is_ht).then_some(query.session_gap_ms).flatten(),
        analytical_storage: query.columnar.then(|| AnalyticalStorageConfig {
            columnar: true,
            time_key: time_key.into(),
            order_by_key: None,
        }),
        ..Default::default()
    }
}

fn current_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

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
    use reddb_engine::transaction::read::SnapshotContext;
    use reddb_rql::ast::{Filter, TableQuery};
    use reddb_types::Value;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
    use std::sync::{Arc, LazyLock};
    const MAX_CACHED_FENCES: usize = 64;
    const MIN_BLOCKS_FOR_SKIP: usize = 4;
    const TOPK_AUTO_DISABLE_MIN_BLOCKS: usize = 8;
    const TOPK_AUTO_DISABLE_STREAK: u32 = 2;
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
            let start = self.recent.partition_point(|r| r.id < block.first_id);
            let rows = self
                .recent
                .get(start..start + usize::from(block.row_count))?;
            if rows.first()?.id != block.first_id
                || rows.last()?.id != block.last_id
                || !rows.is_sorted_by_key(|r| r.timestamp)
            {
                return None;
            }
            let mut eligible = rows.iter().rev().filter(|r| {
                window.is_none_or(|(lo, hi)| (lo..=hi).contains(&r.timestamp))
                    && series.is_none_or(|ids| r.series.is_some_and(|id| ids.contains(&id)))
            });
            let last = eligible.next()?;
            let kth = (k == 1)
                .then_some(last)
                .or_else(|| eligible.nth(k.checked_sub(2)?))?;
            let first = rows.partition_point(|r| r.timestamp < kth.timestamp);
            Some((rows[first].id, last.id, kth.timestamp))
        }
        pub(crate) fn covers_count(&self, base: u64, snap: Option<&SnapshotContext>) -> bool {
            self.countable
                && self.total_rows == base
                && snap.is_none_or(|ctx| {
                    self.writers.is_none_or(|(lo, hi)| {
                        ctx.manager.snapshot_covers_count(&ctx.snapshot, lo, hi)
                    })
                })
        }
        pub(crate) fn is_top_k_auto_disabled(&self) -> bool {
            self.top_k_auto_disabled.load(Ordering::Relaxed)
        }
        pub(crate) fn record_top_k_selectivity(&self, skipped: usize) -> bool {
            let total = self.blocks.len();
            if total < TOPK_AUTO_DISABLE_MIN_BLOCKS {
                return false;
            }
            if skipped.saturating_mul(4) >= total {
                self.top_k_low_prune_streak.store(0, Ordering::Relaxed);
                return false;
            }
            let hit = self.top_k_low_prune_streak.fetch_add(1, Ordering::Relaxed) + 1
                >= TOPK_AUTO_DISABLE_STREAK;
            if hit {
                self.top_k_auto_disabled.store(true, Ordering::Relaxed);
                bump(&TELEMETRY.topk_auto_disabled, 1);
            }
            hit
        }
    }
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
        fn from_view(tbl: &str, tc: &str, v: &PinnedBackingView<'_>) -> Option<Self> {
            Some(Self {
                source_addr: Arc::as_ptr(v.source()) as *const () as usize,
                table_name: tbl.to_string(),
                time_column: tc.to_string(),
                backing_root_page: v.root_page(),
                backing_revision: v.backing_revision(),
                total_entities: v.total_entities(),
                sealed_image: v.source().sealed_primary_image()?,
            })
        }
    }
    struct CachedFenceEntry {
        key: HypertableFenceKey,
        fence: Arc<HypertableBlockFence>,
    }
    static FENCE_CACHE: LazyLock<Mutex<Vec<CachedFenceEntry>>> =
        LazyLock::new(|| Mutex::new(Vec::new()));
    macro_rules! define_telemetry {
        ($($field:ident),+ $(,)?) => {
            struct TelemetryCounters { $($field: AtomicU64,)+ }
            static TELEMETRY: TelemetryCounters = TelemetryCounters { $($field: AtomicU64::new(0),)+ };
            #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
            pub(crate) struct TelemetrySnapshot { $(pub $field: u64,)+ }
            pub(crate) fn telemetry_snapshot() -> TelemetrySnapshot {
                TelemetrySnapshot { $($field: TELEMETRY.$field.load(Ordering::Relaxed),)+ }
            }
        };
    }
    define_telemetry!(
        agg_fences_learned,
        agg_fence_admitted,
        agg_fence_rejected_selectivity,
        agg_blocks_total,
        agg_blocks_skipped,
        agg_cursor_seeks,
        topk_fences_learned,
        topk_admitted,
        topk_blocks_total,
        topk_blocks_skipped,
        topk_early_stops,
        topk_auto_disabled,
        projection_hits,
        projection_rebuilds,
    );
    impl TelemetrySnapshot {
        pub(crate) fn zone_blocks_total(&self) -> u64 {
            self.agg_blocks_total.saturating_add(self.topk_blocks_total)
        }
        pub(crate) fn zone_blocks_candidate_total(&self) -> u64 {
            self.agg_blocks_total
                .saturating_sub(self.agg_blocks_skipped)
                .saturating_add(
                    self.topk_blocks_total
                        .saturating_sub(self.topk_blocks_skipped),
                )
        }
    }
    fn bump(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }
    pub(crate) fn note_projection_hit() {
        bump(&TELEMETRY.projection_hits, 1);
    }
    pub(crate) fn note_projection_rebuild() {
        bump(&TELEMETRY.projection_rebuilds, 1);
    }
    pub(crate) fn note_agg_admitted(total_blocks: usize, skipped_blocks: usize, seeks: usize) {
        bump(&TELEMETRY.agg_fence_admitted, 1);
        bump(&TELEMETRY.agg_blocks_total, total_blocks as u64);
        bump(&TELEMETRY.agg_blocks_skipped, skipped_blocks as u64);
        bump(&TELEMETRY.agg_cursor_seeks, seeks as u64);
    }
    pub(crate) fn note_agg_rejected_selectivity() {
        bump(&TELEMETRY.agg_fence_rejected_selectivity, 1);
    }
    pub(crate) fn note_topk_run(total_blocks: usize, skipped_blocks: usize, early_stopped: bool) {
        bump(&TELEMETRY.topk_admitted, 1);
        bump(&TELEMETRY.topk_blocks_total, total_blocks as u64);
        bump(&TELEMETRY.topk_blocks_skipped, skipped_blocks as u64);
        if early_stopped {
            bump(&TELEMETRY.topk_early_stops, 1);
        }
    }
    pub(crate) fn pruning_time_filter_for_query<'a>(
        spec: &'a HypertableSpec,
        query: &TableQuery,
        filter: &Filter,
    ) -> Option<SealedTimeFilter<'a>> {
        if crate::runtime::function_budget::stored_function_active() {
            return None;
        }
        let col = spec.time_column.as_str();
        const RESERVED: &str = "rid,entity_id,rcreated_at,created_at,rupdated_at,updated_at,red_sequence_id,rcollection,red_collection,rkind,red_kind,row_id";
        if RESERVED.split(',').any(|s| s == col)
            || col.contains('.')
            || col
                .strip_prefix('c')
                .is_some_and(|s| s.parse::<usize>().is_ok())
        {
            return None;
        }
        pruning_time_filter(spec, query.alias.as_deref().unwrap_or(&query.table), filter)
            .map(|p| p.filter)
    }
    pub(crate) fn necessary_i64_time_window(
        filter: &Filter,
        tc: &str,
        qual: &str,
    ) -> Option<Option<(i64, i64)>> {
        let NecessaryTimeBounds { low, high, .. } = necessary_time_bounds(filter, tc, qual)?;
        let (mn, mx) = (i128::from(i64::MIN), i128::from(i64::MAX));
        if low > high || high < mn || low > mx {
            return Some(None);
        }
        Some(Some((low.clamp(mn, mx) as i64, high.clamp(mn, mx) as i64)))
    }
    #[inline]
    fn value_as_exact_i64(value: &Value) -> Option<i64> {
        match value {
            Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) | Value::Duration(n) => {
                Some(*n)
            }
            Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
            _ => None,
        }
    }
    #[inline]
    pub(crate) fn extract_exact_i64_timestamp(e: &UnifiedEntity, tc: &str) -> Option<i64> {
        match &e.data {
            EntityData::Row(r) => value_as_exact_i64(r.get_field(tc)?),
            EntityData::TimeSeries(p) if tc == "timestamp" || tc == "ts" => {
                i64::try_from(p.timestamp_ns).ok()
            }
            EntityData::TimeSeries(p) => value_as_exact_i64(p.fields.get(tc)?),
            _ => None,
        }
    }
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
                    && entity
                        .data
                        .as_row()
                        .is_some_and(|r| super::is_sql_time_row(r, self.time_column))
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
            if self.countable {
                super::record_writer(&mut self.writers, xmin);
            }
            self.total_rows = self.total_rows.saturating_add(1);
            if self.cur_first_id.is_none() {
                self.cur_first_id = Some(id);
                (self.cur_min_ts, self.cur_max_ts) = (ts, ts);
            } else {
                (self.cur_min_ts, self.cur_max_ts) =
                    (self.cur_min_ts.min(ts), self.cur_max_ts.max(ts));
            }
            self.cur_last_id = id;
            self.cur_count = self.cur_count.saturating_add(1);
            if usize::from(self.cur_count) >= TS_BLOCK_ROWS {
                self.flush_block();
            }
        }
        fn flush_block(&mut self) {
            if let Some(first_id) = self.cur_first_id.take() {
                let max_ts = self.cur_max_ts;
                self.blocks.push(PhysicalTimeBlock {
                    first_id,
                    last_id: self.cur_last_id,
                    min_ts: self.cur_min_ts,
                    max_ts,
                    prefix_max_ts: self.prefix_max_ts,
                    row_count: self.cur_count,
                });
                self.prefix_max_ts = self.prefix_max_ts.max(max_ts);
                (self.cur_min_ts, self.cur_max_ts, self.cur_count) = (i64::MAX, i64::MIN, 0);
            }
        }
        pub(crate) fn total_rows(&self) -> u64 {
            self.total_rows
        }
        pub(crate) fn finish(self, expected_rows: u64) -> Option<HypertableBlockFence> {
            self.finish_in_range(expected_rows, expected_rows)
        }
        pub(crate) fn finish_in_range(mut self, lo: u64, hi: u64) -> Option<HypertableBlockFence> {
            if !self.valid || self.total_rows < lo || self.total_rows > hi || self.total_rows == 0 {
                return None;
            }
            self.flush_block();
            (!self.blocks.is_empty()).then(|| HypertableBlockFence {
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
        tbl: &str,
        tc: &str,
        v: &PinnedBackingView<'_>,
    ) -> Option<Arc<HypertableBlockFence>> {
        let key = HypertableFenceKey::from_view(tbl, tc, v)?;
        let hit = FENCE_CACHE
            .lock()
            .iter()
            .find_map(|e| (e.key == key).then(|| Arc::clone(&e.fence)));
        if hit.is_some() {
            note_projection_hit();
        }
        hit
    }
    pub(crate) fn store_cached_fence(
        tbl: &str,
        tc: &str,
        v: &PinnedBackingView<'_>,
        fence: HypertableBlockFence,
        from_agg: bool,
    ) -> Arc<HypertableBlockFence> {
        let arc = Arc::new(fence);
        let Some(key) = HypertableFenceKey::from_view(tbl, tc, v) else {
            return arc;
        };
        cache_fence(key, Arc::clone(&arc));
        let c = if from_agg {
            &TELEMETRY.agg_fences_learned
        } else {
            &TELEMETRY.topk_fences_learned
        };
        bump(c, 1);
        note_projection_rebuild();
        arc
    }
    pub(super) fn cache_verified_fence(
        tbl: &str,
        tc: &str,
        v: &PinnedBackingView<'_>,
        f: HypertableBlockFence,
    ) {
        if let Some(key) = HypertableFenceKey::from_view(tbl, tc, v) {
            cache_fence(key, Arc::new(f));
        }
    }
    fn cache_fence(key: HypertableFenceKey, fence: Arc<HypertableBlockFence>) {
        let mut cache = FENCE_CACHE.lock();
        cache.retain(|e| {
            !(e.key == key
                || (e.key.source_addr == key.source_addr
                    && e.key.table_name == key.table_name
                    && e.key.time_column == key.time_column))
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
        expected_rows: u64,
        revision: u64,
        image: (u32, [u8; 32]),
    ) {
        let Ok(rows) = usize::try_from(expected_rows) else {
            return;
        };
        let blocks = rows.div_ceil(TS_BLOCK_ROWS);
        let Some(reservation) = runtime.try_reserve_query_buffer(
            blocks.saturating_mul(std::mem::size_of::<PhysicalTimeBlock>()),
        ) else {
            return;
        };
        let _ = manager.try_with_pinned_backing(|view| {
            if view.backing_revision() != revision
                || view.total_entities() != expected_rows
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
    pub(crate) fn get_or_build_fence_for_topk(
        table_name: &str,
        time_column: &str,
        view: &PinnedBackingView<'_>,
        cancelled: impl FnMut() -> bool,
    ) -> Result<Option<Arc<HypertableBlockFence>>, StoreError> {
        if let Some(existing) = lookup_cached_fence(table_name, time_column, view) {
            return Ok(Some(existing));
        }
        Ok(
            read_fence(view, HypertableFenceLearner::new(time_column), cancelled)?
                .map(|fence| store_cached_fence(table_name, time_column, view, fence, false)),
        )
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
    pub(crate) struct WindowedBlockPlan {
        pub spans: Vec<(EntityId, EntityId)>,
        pub counted_rows: u64,
        pub total_blocks: usize,
        pub intersected_blocks: usize,
        pub skipped_blocks: usize,
    }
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
        let (mut counted_rows, mut intersected_blocks) = (0u64, 0usize);
        let (mut spans, mut in_span) = (Vec::new(), None::<(EntityId, EntityId)>);
        for b in &fence.blocks {
            if count_whole_blocks && low_ts <= b.min_ts && b.max_ts <= high_ts {
                counted_rows += u64::from(b.row_count);
                spans.extend(in_span.take());
            } else if b.max_ts >= low_ts && b.min_ts <= high_ts {
                intersected_blocks += 1;
                in_span = Some((in_span.map_or(b.first_id, |(f, _)| f), b.last_id));
            } else {
                spans.extend(in_span.take());
            }
        }
        spans.extend(in_span);
        if intersected_blocks.saturating_mul(4) > total_blocks.saturating_mul(3) {
            note_agg_rejected_selectivity();
            return None;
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
    use crate::storage::timeseries::chunk::ts_clock_count_stats_snapshot as clock_stats;
    use hypertable_block_cache as ht_cache;
    use reddb_engine::storage::scan_metrics::capture;
    use std::time::{Duration, Instant};
    type Opts = RedDBOptions;
    type Jv = crate::serde_json::Value;
    const TS_BASE: u64 = 1_700_000_000_000_000_000;
    const SEC_NS: u64 = 1_000_000_000;
    const B78_BASE: u64 = 1_797_721_200_000_000_000;
    const B78_MIN: u64 = 60 * SEC_NS;
    const B78_STEP: u64 = 15 * SEC_NS;
    macro_rules! sql {
        ($rt:expr, $($a:tt)*) => { $rt.exec(&format!($($a)*)) };
    }
    macro_rules! qrows {
        ($rt:expr, $($a:tt)*) => { $rt.rows(&format!($($a)*)) };
    }
    macro_rules! qcnt {
        ($rt:expr, $($a:tt)*) => { count_of($rt, &format!($($a)*)) };
    }
    macro_rules! ts_ins {
        ($rt:expr, $r:expr) => {
            $rt.exec(concat!(
                "INSERT INTO latency (metric,value,tags,timestamp) VALUES ",
                $r
            ))
        };
    }
    fn open_opts(opts: &Opts) -> Rt {
        Rt::with_options(opts.clone()).unwrap()
    }
    fn open_no_cache(opts: &Opts) -> Rt {
        let rt = open_opts(opts);
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt
    }
    fn mem_no_cache() -> Rt {
        let rt = Rt::mem();
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt
    }
    fn temp_opts(name: &str) -> (tempfile::TempDir, Opts) {
        let dir = tempfile::tempdir().unwrap();
        let opts = Opts::persistent(dir.path().join(name));
        (dir, opts)
    }
    fn bounded_opts(name: &str) -> (tempfile::TempDir, Opts) {
        let (dir, opts) = temp_opts(name);
        (
            dir,
            opts.with_bounded_disk_residency(true)
                .with_auto_checkpoint(0),
        )
    }
    fn bounded_disk_opts(name: &str, budget: Option<u64>) -> (tempfile::TempDir, Opts) {
        let (dir, mut opts) = temp_opts(name);
        if let Some(b) = budget {
            opts = opts.with_memory_budget(b);
        }
        opts.bounded_disk_residency = true;
        (dir, opts)
    }
    fn col(rt: &Rt, name: &str) -> Arc<Mgr> {
        rt.db().store().get_collection(name).unwrap()
    }
    fn proj(rt: &Rt, name: &str) -> Option<Arc<SqlProjection>> {
        rt.db().hypertables().sql_projection(name)
    }
    fn create_ht(rt: &Rt, name: &str, iv: &str) {
        sql!(
            rt,
            "CREATE HYPERTABLE {name} TIME_COLUMN ts CHUNK_INTERVAL '{iv}'"
        );
    }
    fn ht_ins(rt: &Rt, tbl: &str, vals: &str) {
        sql!(rt, "INSERT INTO {tbl} (ts, value) VALUES {vals}");
    }
    fn count_of(rt: &Rt, sql: &str) -> i64 {
        match rt.rows(sql)[0].get("n") {
            Some(Value::Integer(n)) => *n,
            other => panic!("{sql} {other:?}"),
        }
    }
    fn win_cnt(rt: &Rt, tbl: &str, lo: u64, hi: u64) -> i64 {
        qcnt!(
            rt,
            "SELECT COUNT(*) AS n FROM {tbl} WHERE ts >= {lo} AND ts <= {hi}"
        )
    }
    fn u64_col(rows: &[UnifiedRecord], name: &str) -> Vec<u64> {
        rows.iter()
            .map(|r| field_as_u64(r.get(name).unwrap()).unwrap())
            .collect()
    }
    fn val_f64(v: Option<&Value>) -> f64 {
        match v {
            Some(Value::Float(f)) => *f,
            Some(Value::Integer(i)) => *i as f64,
            other => panic!("{other:?}"),
        }
    }
    fn val_i64(v: Option<&Value>) -> i64 {
        match v {
            Some(Value::Integer(n)) | Some(Value::BigInt(n)) | Some(Value::Timestamp(n)) => *n,
            other => panic!("{other:?}"),
        }
    }
    fn lcg(s: &mut u64) -> u64 {
        *s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        *s
    }
    fn cached_fence(rt: &Rt, t: &str, c: &str) -> Option<Arc<ht_cache::HypertableBlockFence>> {
        col(rt, t)
            .try_with_pinned_backing(|v| Ok(ht_cache::lookup_cached_fence(t, c, v)))
            .unwrap()
            .unwrap()
    }
    fn insert_batches<T>(rt: &Rt, t: &str, xs: &[T], n: usize, f: impl Fn(&T) -> String) {
        for batch in xs.chunks(n) {
            let vals = batch.iter().map(&f).collect::<Vec<_>>().join(",");
            sql!(rt, "INSERT INTO {t} VALUES {vals}");
        }
    }
    fn insert_range(rt: &Rt, t: &str, tot: usize, step: usize, f: impl Fn(usize) -> String) {
        for s in (0..tot).step_by(step) {
            let vals = (s..(s + step).min(tot))
                .map(&f)
                .collect::<Vec<_>>()
                .join(",");
            sql!(rt, "INSERT INTO {t} VALUES {vals}");
        }
    }
    fn seed_ht3<D: std::fmt::Display>(rt: &Rt, n: &str, iv: &str, xs: &[(i64, D, i64)]) {
        create_ht(rt, n, iv);
        let t = format!("{n} (ts, device_id, metric_val)");
        insert_batches(rt, &t, xs, 250, |(ts, d, v)| format!("({ts},{d},{v})"));
    }
    fn edit_seal(rt: &Rt, table: &str, f: impl FnOnce(&mut ProjectionSeal)) {
        let db = rt.db();
        let mut seal = db.hypertables().projection_seal(table).unwrap();
        f(&mut seal);
        db.hypertables().remember_projection_seal(table, seal);
        db.persist_metadata().unwrap();
    }
    fn host_posting(rt: &Rt) -> Ue {
        let val = encoded_json_tag_probe("a");
        let mgr = col(rt, TS_TAG_IDX);
        let mut rows =
            catalog_rows(&mgr, |e| tag_index_row_matches(e, "latency", "host", &val)).unwrap();
        assert_eq!(rows.len(), 1);
        rows.pop().unwrap()
    }
    fn posted_ids(rt: &Rt) -> Vec<u64> {
        series_ids_from_value(
            host_posting(rt)
                .data
                .as_row()
                .unwrap()
                .get_field("series_ids")
                .unwrap(),
        )
    }
    #[test]
    fn partial_legacy_tag_posting_cannot_hide_matches_after_reopen() {
        let (_d, opts) = temp_opts("legacy-posting.rdb");
        {
            let rt = open_opts(&opts);
            rt.exec("CREATE TIMESERIES latency");
            ts_ins!(rt, r#"('cpu',1,{"host":"a"},1796601600000000000)"#);
            let partial = host_posting(&rt);
            ts_ins!(
                rt,
                r#"('io',2,{"host":"a"},1796601601000000000),('net',3,{"host":"b"},1796601602000000000)"#
            );
            assert_eq!(posted_ids(&rt), [0, 1]);
            col(&rt, TS_TAG_IDX).update(partial.clone()).unwrap();
            rt.db()
                .store()
                .persist_entity_refs_to_pager_wal_only(TS_TAG_IDX, &[&partial])
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let rt = open_opts(&opts);
        assert_eq!(posted_ids(&rt), [0]);
        for pred in ["tags.host = 'a'", "tags.host IN ('a','absent')"] {
            let src = format!("FROM latency WHERE {pred}");
            let ms: Vec<_> = qrows!(rt, "SELECT metric {src}")
                .into_iter()
                .map(|r| r.get("metric").unwrap().clone())
                .collect();
            assert!(
                ms.len() == 2
                    && ms.contains(&Value::text("cpu"))
                    && ms.contains(&Value::text("io"))
            );
            assert_eq!(qcnt!(&rt, "SELECT COUNT(*) AS n {src}"), 2);
        }
        assert_eq!(posted_ids(&rt), [0]);
    }
    #[test]
    fn shared_tag_keeps_all_series_after_reopen() {
        for cluster in [false, true] {
            let (_d, mut opts) = temp_opts("shared-tags.rdb");
            if cluster {
                opts = opts
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .unwrap();
            }
            {
                let rt = open_opts(&opts);
                rt.exec("CREATE TIMESERIES latency");
                if cluster {
                    rt.checkpoint().unwrap();
                }
                ts_ins!(
                    rt,
                    r#"('cpu',1,{"host":"a"},1796601600000000000),('io',2,{"host":"a"},1796601601000000000)"#
                );
            }
            let rt = open_opts(&opts);
            assert_eq!(posted_ids(&rt), [0, 1]);
            for q in [
                "SELECT value FROM latency",
                "SELECT value FROM latency WHERE tags.host = 'a'",
            ] {
                assert_eq!(rt.rows(q).len(), 2);
            }
            ts_ins!(rt, r#"('net',3,{"host":"a"},1796601602000000000)"#);
            assert_eq!(
                rt.rows("SELECT value FROM latency WHERE tags.host = 'a'")
                    .len(),
                3
            );
        }
    }
    #[test]
    fn concurrent_series_ids_keep_their_tags_and_index_membership() {
        let store = Store::new();
        let start = std::sync::Barrier::new(8);
        let ids: Vec<_> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..8)
                .map(|i| {
                    let (st, bar) = (&store, &start);
                    s.spawn(move || {
                        let tags = HashMap::from([
                            ("region".into(), "south".into()),
                            ("host".into(), (i % 4).to_string()),
                        ]);
                        bar.wait();
                        (
                            intern_timeseries_series(st, "cpu", "busy", &tags).unwrap(),
                            tags,
                        )
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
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
            lookup_tag_index(&store, "cpu", "region", &["south".into()]),
            Some(distinct)
        );
    }
    #[test]
    fn ordinary_rows_borrow_and_interned_timeseries_tags_are_hydrated() {
        use crate::storage::unified::entity::{TimeSeriesData, TimeSeriesPointKind};
        let st = Store::new();
        let row = Ue::table_row(
            EntityId::new(1),
            "rows",
            1,
            vec![Value::Array(vec![Value::text("large payload"); 256])],
        );
        let ord = hydrate_timeseries_entity_ref(&st, &row);
        assert!(matches!(ord, Cow::Borrowed(_)) && std::ptr::eq(ord.as_ref(), &row));
        let tags = HashMap::from([("host".into(), "server-1".into())]);
        let series = table_row_entity(
            TS_SERIES,
            [
                ("collection", Value::text("metrics")),
                ("series_id", Value::UnsignedInteger(42)),
                ("tags", encoded_timeseries_tags_value(&tags)),
            ],
        );
        st.insert_auto(TS_SERIES, series).unwrap();
        let pt_kind = EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
            series: "metrics".into(),
            metric: "cpu".into(),
        }));
        let pt_data = EntityData::TimeSeries(Box::new(TimeSeriesData {
            metric: "cpu".into(),
            series_id: Some(42),
            timestamp_ns: 1,
            value: 7.0,
            ..Default::default()
        }));
        let point = Ue::new(EntityId::new(2), pt_kind, pt_data);
        let hydrated = hydrate_timeseries_entity_ref(&st, &point);
        assert!(matches!(hydrated, Cow::Owned(_)));
        let EntityData::TimeSeries(data) = &hydrated.data else {
            panic!()
        };
        assert_eq!(data.tags, tags);
        assert!(matches!(
            hydrate_timeseries_entity_ref(&st, &hydrated),
            Cow::Borrowed(_)
        ));
        let EntityData::TimeSeries(orig) = &point.data else {
            panic!()
        };
        assert!(orig.tags.is_empty());
    }
    #[test]
    fn cached_tag_lookups_share_the_paged_dictionary_until_it_changes() {
        let (_d, opts) = temp_opts("tag-lookups.rdb");
        {
            let db = open_opts(&opts);
            db.exec("CREATE TIMESERIES latency");
            ts_ins!(
                db,
                r#"('cpu',1,{"host":"a","tier":1,"ready":true},1796601600000000000),('io',2,{"host":"a","tier":"1","ready":false},1796601601000000000),('cpu',3,{"host":"b"},1796601602000000000),('cpu',4,{},1796601603000000000)"#
            );
            db.checkpoint().unwrap();
        }
        let db = open_opts(&opts);
        let st = db.db().store();
        let lookup = |k, t: &str| {
            let vs = value_to_tag_index_texts(&Value::text(t)).unwrap();
            lookup_tag_index(&st, "latency", k, &vs).unwrap()
        };
        let hosts = lookup("host", "a");
        assert_eq!(hosts.len(), 2);
        let (_, reads) = capture(|| {
            assert!(lookup("host", "new").is_empty() && lookup("unknown", "a").is_empty());
            let tier = lookup("tier", "1");
            assert!(tier.len() == 1 && tier.is_subset(&hosts));
            let exp = encoded_json_tag_probe("a");
            for id in &hosts {
                assert_eq!(
                    kept_series_tags(&st, "latency", *id).unwrap().get("host"),
                    Some(&exp)
                );
            }
        });
        assert_eq!(reads.logical_page_reads, 0);
        let rows = db
            .rows("SELECT metric FROM latency WHERE tags.host IN ('a','b') AND tags.ready = false");
        assert!(rows.len() == 1 && rows[0].get("metric") == Some(&Value::text("io")));
        ts_ins!(db, r#"('net',5,{"host":"new"},1796601604000000000)"#);
        assert_eq!(lookup("host", "new").len(), 1);
        let dict = col(&db, TS_SERIES);
        for row in catalog_rows(&dict, |_| true).unwrap() {
            assert!(dict.delete(row.id).unwrap());
        }
        assert!(lookup("host", "a").is_empty() && lookup("host", "new").is_empty());
    }
    #[test]
    fn cached_tag_lookups_are_scoped_and_accept_plain_labels() {
        let st = Store::new();
        for (c, h) in [("cpu", "a"), ("io", "b")] {
            intern_timeseries_series(&st, c, "load", &HashMap::from([("host".into(), h.into())]))
                .unwrap();
        }
        let vals = value_to_tag_index_texts(&Value::text("a")).unwrap();
        let lookup = |n| lookup_tag_index(&st, n, "host", &vals).unwrap();
        assert_eq!(lookup("cpu"), HashSet::from([0]));
        assert!(lookup("io").is_empty());
        assert_eq!(lookup("cpu"), HashSet::from([0]));
        assert!(value_to_tag_index_texts(&Value::Integer(1)).is_none());
        assert!(value_to_tag_index_texts(&Value::Boolean(true)).is_none());
    }
    #[test]
    fn repeated_points_reuse_paged_series_tags_until_the_dictionary_changes() {
        let (_d, opts) = temp_opts("point-tags.rdb");
        {
            let rt = open_opts(&opts);
            rt.exec("CREATE TIMESERIES latency");
            ts_ins!(
                rt,
                r#"('cpu',1,{"host":"a"},1796601600000000000),('cpu',2,{"host":"a"},1796601601000000000)"#
            );
            rt.checkpoint().unwrap();
        }
        let rt = open_opts(&opts);
        let (st, dict) = (rt.db().store(), col(&rt, TS_SERIES));
        let pts = catalog_rows(&col(&rt, "latency"), |_| true).unwrap();
        assert_eq!(pts.len(), 2);
        let read = |p| match &hydrate_timeseries_entity_ref(&st, p).data {
            EntityData::TimeSeries(d) => d.tags.clone(),
            _ => panic!(),
        };
        let first = read(&pts[0]);
        assert_eq!(first.get("host"), Some(&encoded_json_tag_probe("a")));
        let (next, m) = capture(|| read(&pts[1]));
        assert!(next == first && m.logical_page_reads == 0);
        let entries = catalog_rows(&dict, |_| true).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(dict.delete(entries[0].id).unwrap());
        assert!(read(&pts[0]).is_empty());
    }
    #[test]
    fn live_series_cache_hits_and_auto_invalidates_on_stamp_change() {
        let st = Store::new();
        let ta = HashMap::from([("host".into(), "srv1".into())]);
        let tb = HashMap::from([("host".into(), "srv2".into())]);
        let intern = |t| intern_timeseries_series(&st, "cpu", "usage", t).unwrap();
        assert_eq!(intern(&ta), 0);
        assert_eq!(intern(&ta), 0);
        assert!(st.timeseries_series_cache.read().is_some());
        let mut bi = TimeseriesBatchInterner::default();
        assert_eq!(bi.intern(&st, "cpu", "usage", &tb).unwrap(), 1);
        assert_eq!(intern(&tb), 1);
        remove_timeseries_series_dictionary(&st, "cpu");
        assert!(st.timeseries_series_cache.read().is_none());
        assert_eq!(intern(&tb), 0);
    }
    #[test]
    fn multi_row_insert_reuses_interleaved_tags_and_distinguishes_metrics_and_types() {
        let rt = Rt::mem();
        rt.exec("CREATE TIMESERIES latency");
        let before = INSERT_SERIES_HITS.with(std::cell::Cell::get);
        let res = ts_ins!(
            rt,
            r#"('cpu',1,{"host":"a","rack":1},1000),('cpu',2,{"host":"a","rack":"1"},2000),('cpu',3,{"host":"a","rack":1},3000),('io',4,{"host":"a","rack":1},4000),('cpu',5,{"host":"a","rack":"1"},5000),('cpu',6,{"host":"a","rack":1},6000)"#
        );
        assert_eq!(res.affected_rows, 6);
        assert_eq!(INSERT_SERIES_HITS.with(std::cell::Cell::get) - before, 2);
        assert_eq!(posted_ids(&rt), [0, 1, 2]);
        let mut pts = Vec::new();
        col(&rt, "latency")
            .try_for_each_entity(usize::MAX, |e| {
                if let EntityData::TimeSeries(p) = &e.data {
                    pts.push((p.timestamp_ns, p.series_id.unwrap()));
                }
                true
            })
            .unwrap();
        pts.sort_unstable();
        assert_eq!(
            pts,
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
        let st = Store::new();
        let mut batch = TimeseriesInsertBatch::default();
        let prep = batch
            .prepare(vec![("tags".into(), Value::text(r#"{"host":"a"}"#))])
            .unwrap()
            .unwrap();
        let mut intern = || {
            intern_timeseries_insert(&st, "cpu", "load", &prep.tags, Some(&mut prep.key)).unwrap()
        };
        assert_eq!(intern(), 0);
        remove_timeseries_series_dictionary(&st, "cpu");
        remove_rows_matching(&st, TS_TAG_IDX, "collection", "cpu");
        assert_eq!(
            intern_timeseries_series(&st, "cpu", "load", &HashMap::new()).unwrap(),
            0
        );
        assert_eq!(intern(), 1);
    }
    #[test]
    fn invalid_tags_after_batch_hit_leave_no_points() {
        let rt = Rt::mem();
        rt.exec("CREATE TIMESERIES latency");
        let err = rt.exec_err(r#"INSERT INTO latency (metric,value,tags,timestamp) VALUES ('cpu',1,'{"host":"a"}',1000),('cpu',2,'{"host":"a"}',2000),('cpu',3,'bad',3000)"#);
        assert!(err
            .to_string()
            .contains("timeseries tags must be valid JSON"));
        assert!(rt.rows("SELECT value FROM latency").is_empty());
    }
    #[test]
    fn multi_row_timeseries_insert_batches_wal_and_survives_reopen() {
        let (_d, opts) = temp_opts("ts-batch.rdb");
        {
            let rt = open_opts(&opts);
            rt.exec("CREATE TIMESERIES metrics RETENTION 7 d");
            insert_range(&rt, "metrics (metric,value,tags,timestamp)", 50, 50, |i| {
                let (v, h, ts) = (10.0 + i as f64, i % 10, TS_BASE + i as u64 * 1_000_000);
                format!("('cpu.usage',{v:.1},{{host:'srv{h}'}},{ts})")
            });
            assert_eq!(count_of(&rt, "SELECT COUNT(*) AS n FROM metrics"), 50);
        }
        let rt = open_opts(&opts);
        assert_eq!(count_of(&rt, "SELECT COUNT(*) AS n FROM metrics"), 50);
        assert_eq!(
            rt.rows("SELECT value FROM metrics WHERE tags.host = 'srv3'")
                .len(),
            5
        );
    }
    #[test]
    fn sealed_hypertable_one_bit_clock_count_parity_rollback_eviction_and_reopen() {
        use crate::storage::memory_pools::MemoryPool;
        use crate::storage::timeseries::chunk::{
            ts_clock_count_override_lock, ScopedTsClockCountOverride,
        };
        let _guard = ts_clock_count_override_lock();
        let (_d, opts) = bounded_opts("ts-clock-sql.rdb");
        let opts = opts.with_memory_budget(64 * 1024 * 1024);
        const PERIOD: u64 = 1_000_000;
        let (mut pts, mut seed) = (Vec::new(), 0x5EED_C10Cu64);
        for c in 0..2u64 {
            let base = TS_BASE + c * SEC_NS + 10 * PERIOD;
            for i in 0..200u64 {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                let ts = (base + i * PERIOD).wrapping_add_signed((seed % 41) as i64 - 20);
                pts.push((ts, ((c * 200 + i) % 17) as f64 * 0.5));
            }
        }
        pts.sort_by_key(|p| p.0);
        let o_cnt = |lo, hi| pts.iter().filter(|&&(t, _)| (lo..=hi).contains(&t)).count() as i64;
        let o_sum = |lo, hi| -> f64 {
            pts.iter()
                .filter(|&&(t, _)| (lo..=hi).contains(&t))
                .map(|p| p.1)
                .sum()
        };
        let (w_lo, w_hi) = (TS_BASE + 10 * PERIOD, TS_BASE + 90 * PERIOD - 1);
        {
            let rt = open_no_cache(&opts);
            create_ht(&rt, "sensor_clock", "1s");
            insert_batches(&rt, "sensor_clock (ts, value)", &pts, 50, |(t, v)| {
                format!("({t},{v})")
            });
            assert_eq!(rt.seal_hypertable_chunks("sensor_clock").unwrap(), 2);
            assert!(proj(&rt, "sensor_clock").is_some());
            let db = rt.db();
            let hts = db.hypertables();
            let proof_bytes = hts.clock_proof_bytes_in_use();
            assert!(proof_bytes > 0);
            rt.refresh_memory_accounting();
            assert!(rt.memory_accounting().used_bytes(MemoryPool::IndexMemory) >= proof_bytes);
            let before = clock_stats();
            for (lo, hi) in [
                (w_lo, w_hi),
                (TS_BASE + 50 * PERIOD, TS_BASE + SEC_NS + 120 * PERIOD - 1),
                (TS_BASE + 100 * PERIOD, TS_BASE + 20 * PERIOD),
            ] {
                assert_eq!(win_cnt(&rt, "sensor_clock", lo, hi), o_cnt(lo, hi));
            }
            assert!(clock_stats().resolved_total > before.resolved_total);
            let r = qrows!(rt, "SELECT COUNT(*) AS n, SUM(value) AS s FROM sensor_clock WHERE ts >= {w_lo} AND ts <= {w_hi}");
            assert_eq!(r[0].get("n"), Some(&Value::Integer(o_cnt(w_lo, w_hi))));
            assert!((val_f64(r[0].get("s")) - o_sum(w_lo, w_hi)).abs() < 1e-9);
            {
                let _disabled = ScopedTsClockCountOverride::force(false);
                let pre = clock_stats();
                assert!(!pre.enabled);
                assert_eq!(win_cnt(&rt, "sensor_clock", w_lo, w_hi), o_cnt(w_lo, w_hi));
                assert_eq!(clock_stats().resolved_total, pre.resolved_total);
            }
            let ev_before = clock_stats();
            assert_eq!(hts.evict_clock_proofs() as u64, proof_bytes);
            assert_eq!(hts.clock_proof_bytes_in_use(), 0);
            assert!(clock_stats().proofs_evicted_total >= ev_before.proofs_evicted_total + 2);
            assert!(proj(&rt, "sensor_clock").is_some());
            assert_eq!(win_cnt(&rt, "sensor_clock", w_lo, w_hi), o_cnt(w_lo, w_hi));
            rt.checkpoint().unwrap();
        }
        let rt = open_no_cache(&opts);
        let (lo, hi) = (TS_BASE + 25 * PERIOD, TS_BASE + SEC_NS + 75 * PERIOD - 1);
        let exp = o_cnt(lo, hi);
        assert_eq!(win_cnt(&rt, "sensor_clock", lo, hi), exp);
        let before_q2 = clock_stats();
        assert_eq!(win_cnt(&rt, "sensor_clock", lo, hi), exp);
        assert!(clock_stats().resolved_total > before_q2.resolved_total);
    }
    #[test]
    fn b51_checkpoint_tail_chunk_multi_device_clock_proof_group_by_and_top_k_survive_reopen() {
        std::thread::Builder::new()
            .name("b51-hypertable-e2e".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(b51_checkpoint_tail_chunk_multi_device_clock_proof_group_by_and_top_k_body)
            .unwrap()
            .join()
            .unwrap();
    }
    fn b51_checkpoint_tail_chunk_multi_device_clock_proof_group_by_and_top_k_body() {
        let (_d, opts) = bounded_opts("b51-hypertable.rdb");
        const CHUNKS: u64 = 10;
        const CHUNK: u64 = 10 * SEC_NS;
        const TICKS: u64 = 100;
        const PERIOD: u64 = CHUNK / TICKS;
        const DEVS: u64 = 10;
        let mut all_rows = Vec::with_capacity((CHUNKS * TICKS * DEVS) as usize);
        for c in 0..CHUNKS {
            for t in 0..TICKS {
                let ts = TS_BASE + c * CHUNK + t * PERIOD;
                for d in 0..DEVS {
                    all_rows.push((
                        ts,
                        format!("dev_{d:02}"),
                        ((c * 100 + t + d * 7) % 1000) as f64 * 0.5,
                    ));
                }
            }
        }
        let (s_lo, s_hi) = (TS_BASE + CHUNK, TS_BASE + 8 * CHUNK - 1);
        let (t_lo, t_hi) = (TS_BASE + 5 * CHUNK, TS_BASE + 9 * CHUNK + 50 * PERIOD);
        let cnt_in = |lo, hi| all_rows.iter().filter(|r| (lo..=hi).contains(&r.0)).count() as i64;
        let (s_exp, t_exp) = (cnt_in(s_lo, s_hi), cnt_in(t_lo, t_hi));
        assert_eq!((s_exp, t_exp), (7_000, 4_510));
        let max_ts = TS_BASE + (CHUNKS - 1) * CHUNK + (TICKS - 1) * PERIOD;
        let check = |rt: &Rt, zero_scan: bool, exp_s: i64| {
            let (n, m) = capture(|| win_cnt(rt, "bench_ts", s_lo, s_hi));
            assert_eq!(n, exp_s);
            let scan = m.count_scan.unwrap();
            assert_eq!(scan.matched, exp_s as u64);
            if zero_scan {
                assert_eq!(scan.resident + scan.decoded, 0);
            }
            assert_eq!(win_cnt(rt, "bench_ts", t_lo, t_hi), t_exp + (exp_s - s_exp));
            let groups = qrows!(rt, "SELECT device_id, COUNT(*) AS cnt, AVG(val) AS avg_v FROM bench_ts WHERE ts >= {s_lo} AND ts <= {s_hi} GROUP BY device_id ORDER BY device_id");
            assert_eq!(groups.len(), DEVS as usize);
            if exp_s == s_exp {
                for dev in 0..DEVS {
                    let (dn, rec) = (format!("dev_{dev:02}"), &groups[dev as usize]);
                    assert_eq!(
                        (rec.get("device_id"), rec.get("cnt")),
                        (Some(&Value::text(dn.clone())), Some(&Value::Integer(700)))
                    );
                    let sum: f64 = all_rows
                        .iter()
                        .filter(|r| (s_lo..=s_hi).contains(&r.0) && r.1 == dn)
                        .map(|r| r.2)
                        .sum();
                    assert!((val_f64(rec.get("avg_v")) - sum / 700.0).abs() < 1e-9);
                }
            }
            for (cols, q, len, exp_ts) in [
                ("ts, device_id, val", "DESC LIMIT 10", 10, max_ts),
                (
                    "ts, device_id",
                    "DESC LIMIT 5 OFFSET 10",
                    5,
                    max_ts - PERIOD,
                ),
                ("ts, device_id", "ASC LIMIT 10", 10, TS_BASE),
            ] {
                let rows = qrows!(rt, "SELECT {cols} FROM bench_ts ORDER BY ts {q}");
                assert!(
                    rows.len() == len
                        && rows
                            .iter()
                            .all(|r| r.get("ts") == Some(&Value::Integer(exp_ts as i64)))
                );
            }
        };
        {
            let rt = open_no_cache(&opts);
            create_ht(&rt, "bench_ts", "10s");
            insert_batches(
                &rt,
                "bench_ts (ts,device_id,val)",
                &all_rows,
                50,
                |(t, d, v)| format!("({t},'{d}',{v})"),
            );
            let before = clock_stats();
            rt.checkpoint().unwrap();
            assert_eq!(rt.columnar_chunk_count("bench_ts"), 9);
            assert!(clock_stats().proofs_built_total >= before.proofs_built_total + 9);
            let p = proj(&rt, "bench_ts").unwrap();
            assert_eq!(
                (p.blocks.len(), &p.unsealed_windows),
                (9, &vec![(TS_BASE + 9 * CHUNK, TS_BASE + 10 * CHUNK)])
            );
            let before_q = clock_stats();
            check(&rt, true, s_exp);
            assert!(clock_stats().resolved_total > before_q.resolved_total);
        }
        {
            let (rt, boot) = capture(|| open_opts(&opts));
            assert_eq!(boot.projection_rows_checked, 0);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            assert!(proj(&rt, "bench_ts").is_some());
            let b_cold = clock_stats();
            check(&rt, true, s_exp);
            assert!(clock_stats().proofs_built_total > b_cold.proofs_built_total);
            let b_warm = clock_stats();
            check(&rt, true, s_exp);
            assert!(clock_stats().resolved_total > b_warm.resolved_total);
            let late = TS_BASE + 2 * CHUNK + 5 * PERIOD;
            sql!(
                rt,
                "INSERT INTO bench_ts (ts,device_id,val) VALUES ({late},'dev_00',42.0)"
            );
            assert_eq!(win_cnt(&rt, "bench_ts", s_lo, s_hi), s_exp + 1);
            rt.checkpoint().unwrap();
        }
        assert_eq!(
            win_cnt(&open_no_cache(&opts), "bench_ts", s_lo, s_hi),
            s_exp + 1
        );
    }
    #[test]
    fn saved_window_counts_only_decode_edges_and_recheck_writes() {
        use crate::storage::unified::ts_block_summary::TS_BLOCK_ROWS;
        let (_d, opts) = bounded_opts("windows.rdb");
        let opts = opts.with_checkpoint_columnar_emission_budget_chunks(1);
        let open = || {
            let mut rt = open_no_cache(&opts);
            rt.stop_background_tasks_for_test();
            rt
        };
        let t = |i: i64| TS_BASE as i64 + i * 1_000_000;
        {
            let rt = open();
            create_ht(&rt, "meters", "1s");
            insert_range(&rt, "meters (ts, meter)", 2500, 100, |i| {
                format!("({},{})", t(i as i64), i % 2)
            });
            rt.checkpoint().unwrap();
        }
        let rt = open();
        let check = |pred: &str, exp: i64| {
            let (n, m) = capture(|| qcnt!(&rt, "SELECT COUNT(*) AS n FROM meters WHERE {pred}"));
            assert_eq!(n, exp);
            m.count_scan.unwrap_or_default()
        };
        let (t100, t2400, t50, t500, t600, t700) = (t(100), t(2400), t(50), t(500), t(600), t(700));
        let win = format!("ts > {t100} AND ts < {t2400}");
        check(&format!("ts >= {TS_BASE} AND ts <= {}", t(2499)), 2500);
        check(&win, 2299);
        let scan = check(&format!("ts >= {} AND ts <= {}", t100 + 1, t2400 - 1), 2299);
        assert!(scan.decoded > 0 && scan.decoded <= 2 * TS_BLOCK_ROWS as u64);
        check(&format!("{win} AND meter = 0"), 1149);
        check(&format!("{win} AND ts != {t500}"), 2298);
        check(&format!("ts < {} OR ts >= {}", t(10), t(2490)), 20);
        let late = format!("INSERT INTO meters (ts, meter) VALUES ({}, 0)", t(501));
        rt.exec("BEGIN");
        rt.exec(&late);
        check(&win, 2300);
        rt.exec("ROLLBACK");
        check(&win, 2299);
        rt.exec(&late);
        check(&win, 2300);
        rt.exec("ALTER TABLE meters SET APPEND_ONLY = false");
        sql!(rt, "UPDATE meters SET ts = {t50} WHERE ts = {t600}");
        sql!(rt, "DELETE FROM meters WHERE ts = {t700}");
        check(&win, 2298);
        rt.checkpoint().unwrap();
        drop(rt);
        assert_eq!(
            qcnt!(&open(), "SELECT COUNT(*) AS n FROM meters WHERE {win}"),
            2298
        );
    }
    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn first_filtered_window_after_revalidation_skips_old_blocks_without_a_second_scan() {
        if crate::ran_with_test_env(&[]) {
            return;
        }
        let (_d, opts) = bounded_opts("first-window.rdb");
        {
            let rt = open_opts(&opts);
            create_ht(&rt, "samples", "1h");
            insert_range(&rt, "samples (ts,park,value)", 2048, 256, |i| {
                format!("({},{},{i})", i / 2, i % 2)
            });
            rt.seal_hypertable_chunks("samples").unwrap();
            rt.checkpoint().unwrap();
            edit_seal(&rt, "samples", |s| s.digest[0] ^= 1);
        }
        let (rt, boot) = capture(|| open_opts(&opts));
        assert_eq!(boot.projection_rows_checked, 2048);
        let before = ht_cache::telemetry_snapshot();
        let rows = rt.rows("SELECT * FROM samples WHERE ts >= 1004 AND park = 1 AND ts < 1024 ORDER BY ts DESC LIMIT 64");
        let after = ht_cache::telemetry_snapshot();
        let exp: Vec<_> = (1004u64..1024).rev().map(|ts| ts * 2 + 1).collect();
        assert_eq!(u64_col(&rows, "value"), exp);
        assert_eq!(after.projection_rebuilds, before.projection_rebuilds);
        assert!(after.projection_hits > before.projection_hits);
        assert!(after.topk_blocks_skipped > before.topk_blocks_skipped);
    }
    #[test]
    fn a_checkpoint_reads_the_rows_once_for_all_finished_blocks() {
        let (_d, opts) = temp_opts("blocks.rdb");
        let rt = open_no_cache(&opts);
        create_ht(&rt, "cpu", "10s");
        let reads = || TIME_BLOCK_READS.with(std::cell::Cell::get);
        for (from, to, finished) in [(0u64, 120u64, 11usize), (120, 150, 14)] {
            let rows = (from..to)
                .map(|i| format!("({},{i})", i * SEC_NS))
                .collect::<Vec<_>>()
                .join(",");
            ht_ins(&rt, "cpu", &rows);
            let before = reads();
            rt.checkpoint().unwrap();
            assert_eq!(reads() - before, 1);
            assert_eq!(rt.columnar_chunk_count("cpu"), finished);
            assert_eq!(proj(&rt, "cpu").unwrap().blocks.len(), finished);
            rt.checkpoint().unwrap();
            assert_eq!(reads() - before, 1);
        }
    }
    #[test]
    fn time_blocks_are_complete_with_a_full_buffer_and_a_wrong_counter() {
        let rt = Rt::mem();
        create_ht(&rt, "cpu", "10s");
        for i in 0..8u64 {
            for b in 0..6u64 {
                ht_ins(&rt, "cpu", &format!("({},{i})", (b * 10 + 7 - i) * SEC_NS));
            }
        }
        let (db, mgr) = (rt.db(), col(&rt, "cpu"));
        let expected: Vec<Vec<_>> = (0..6u64)
            .map(|b| {
                (0..8u64)
                    .map(|k| ((b * 10 + k) * SEC_NS, (7 - k) as f64))
                    .collect()
            })
            .collect();
        for (buf, wrong, exp_reads) in [
            (48, false, 1..=1),
            (48, true, 2..=2),
            (20, false, 1..=6),
            (1, true, 2..=6),
        ] {
            let mut metas = db.hypertables().show_chunks("cpu");
            assert_eq!(metas.len(), 6);
            if wrong {
                (metas[2].row_count, metas[4].row_count) = (3, 100);
            }
            let (blocks, reads) =
                build_time_blocks(&mgr, "ts", &metas, buf, |_| {}, |_, p| Ok(p)).unwrap();
            assert_eq!(blocks, expected);
            assert!(exp_reads.contains(&reads));
        }
    }
    #[test]
    fn low_memory_reopen_learns_only_time_bounds_without_sealing_unverified_data() {
        let (_d, opts) = bounded_opts("bounded-window.rdb");
        let name = "bounded_history";
        let _original = {
            let rt = open_opts(&opts);
            create_ht(&rt, name, "1h");
            insert_range(&rt, "bounded_history (ts,park,value)", 4096, 256, |id| {
                let ts = if id == 1 { 2046 } else { id / 2 };
                format!("({ts},{},{id})", id % 2)
            });
            rt.seal_hypertable_chunks(name).unwrap();
            rt.checkpoint().unwrap();
            col(&rt, name).backing_source().as_ref().map(Arc::downgrade)
        };
        let rt = open_opts(&opts.with_memory_budget(768 << 20));
        let db = rt.db();
        let (reg, mgr) = (db.hypertables(), col(&rt, name));
        let (spec, contract, chunks) = (
            reg.get(name).unwrap(),
            db.collection_contract_arc(name).unwrap(),
            reg.show_chunks(name),
        );
        let mut stale = reg.projection_seal(name).unwrap();
        stale.digest[0] ^= 1;
        reg.remember_projection_seal(name, stale);
        assert!(cached_fence(&rt, name, "ts").is_none());
        rt.refresh_memory_accounting();
        let free =
            rt.memory_budget().resolved_bytes - rt.memory_accounting().admission_committed_bytes();
        let pressure = rt
            .try_reserve_query_buffer((free - 128 * 1024) as usize)
            .unwrap();
        assert!(rt.try_reserve_query_buffer(mgr.count() * 128).is_none());
        let verify = |p| verified_projection(&rt, reg, &spec, &chunks, &mgr, &contract, p);
        assert!(verify(ProjectionRefresh::Checkpoint).is_none());
        assert!(cached_fence(&rt, name, "ts").is_none());
        let (projection, scan) = capture(|| verify(ProjectionRefresh::Reopen));
        assert!(projection.is_none() && scan.projection_rows_checked == 0);
        assert_eq!(reg.projection_seal(name), Some(stale));
        let fence = cached_fence(&rt, name, "ts").unwrap();
        assert_eq!(
            (fence.total_rows, fence.blocks.len(), fence.blocks[0].max_ts),
            (4096, 16, 2046)
        );
        drop(pressure);
        let q = "SELECT * FROM bounded_history WHERE ts >= 2045 AND park = 1 AND ts < 2047 ORDER BY ts DESC LIMIT 64";
        let ids = u64_col(&rt.rows(q), "value");
        assert!(
            ids.len() == 3 && ids[2] == 4091 && ids[..2].contains(&1) && ids[..2].contains(&4093)
        );
        assert!(Arc::ptr_eq(&fence, &cached_fence(&rt, name, "ts").unwrap()));
    }
    #[test]
    fn reopened_append_learns_base_bounds_and_keeps_replayed_rows_visible() {
        use hypertable_block_cache::lookup_cached_fence;

        let options = |directory: &std::path::Path| {
            RedDBOptions::persistent(directory.join("history.rdb"))
                .with_bounded_disk_residency(true)
                .with_auto_checkpoint(0)
        };
        let name = "replayed_history";
        let write = |path: &std::path::Path, case: &str| {
            let rt = RedDBRuntime::with_options(options(path)).unwrap();
            rt.execute_query(
                "CREATE HYPERTABLE replayed_history TIME_COLUMN ts CHUNK_INTERVAL '1h'",
            )
            .unwrap();
            for start in (0..1024).step_by(256) {
                let values = (start..start + 256)
                    .map(|id| format!("({id}, {}, {id})", id % 2))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO replayed_history (ts, park, value) VALUES {values}"
                ))
                .unwrap();
            }
            if case == "sealed" {
                rt.seal_hypertable_chunks(name).unwrap();
                rt.checkpoint().unwrap();
            } else if case == "replayed" {
                rt.checkpoint_local_with_options(Default::default(), None, true, || {})
                    .unwrap();
            }
            rt.execute_query(
                "INSERT INTO replayed_history (ts, park, value) VALUES (3600000000010, 1, 1024), (3600000000020, 0, 1025)",
            )
            .unwrap();
            if case == "clean" {
                rt.checkpoint_local_with_options(Default::default(), None, true, || {})
                    .unwrap();
            }
            rt
        };
        for case in ["sealed", "replayed", "clean"] {
            let dir = crate::runtime::chunk_list::run_hypertable_writer(
                "runtime::impl_timeseries::hydration_tests::reopened_append_learns_base_bounds_and_keeps_replayed_rows_visible",
                case, write,
            );
            let rt = RedDBRuntime::with_options(options(dir.path())).unwrap();
            let db = rt.db();
            let manager = db.store().get_collection(name).unwrap();
            assert_eq!(manager.count(), 1026);
            assert_eq!(
                rt.columnar_chunk_count(name),
                usize::from(case == "sealed"),
                "{case}"
            );
            assert_eq!(
                manager.clean_backing_cut().is_some(),
                case == "clean",
                "{case}"
            );
            assert!(db.hypertables().sql_projection(name).is_none());
            let cached = || {
                manager
                    .try_with_pinned_backing(|view| Ok(lookup_cached_fence(name, "ts", view)))
                    .unwrap()
                    .unwrap()
                    .expect("base bounds cached before the first query")
            };
            let fence = cached();
            assert_eq!(
                fence.total_rows,
                if case == "clean" { 1026 } else { 1024 },
                "{case}"
            );
            assert_eq!(
                fence.blocks.len(),
                if case == "clean" { 5 } else { 4 },
                "{case}"
            );
            let sql = "SELECT * FROM replayed_history WHERE ts >= 1020 AND park = 1 \
                       AND ts < 3600000000030 ORDER BY ts DESC LIMIT 2";
            let rows = rt.execute_query(sql).unwrap().result.records;
            let ids = rows
                .iter()
                .map(|row| field_as_u64(row.get("value").unwrap()).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(ids, [1024, 1023]);
            assert!(Arc::ptr_eq(&fence, &cached()));
        }
    }

    #[test]
    fn revalidation_rejects_a_backing_with_an_unreported_tail() {
        let (_d, opts) = bounded_disk_opts("short.rdb", None);
        let name = "short_history";
        {
            let rt = open_opts(&opts);
            create_ht(&rt, name, "10s");
            let ov = overflow_payload();
            sql!(rt, "INSERT INTO {name} (ts,value,payload) VALUES (1,1,''),(2,2,''),(3,3,''),(4,4,''),(10000000005,42,'{ov}')");
            rt.checkpoint().unwrap();
            assert_eq!(rt.columnar_chunk_count(name), 1);
        }
        let rt = open_opts(&opts);
        let db = rt.db();
        let (reg, mgr) = (db.hypertables(), col(&rt, name));
        let (spec, chunks, contract) = (
            reg.get(name).unwrap(),
            reg.show_chunks(name),
            db.collection_contract_arc(name).unwrap(),
        );
        let short = Arc::new(Mgr::new(name));
        let expected = mgr
            .try_with_pinned_backing(|v| {
                assert_eq!(v.total_entities(), 5);
                short.install_backing(
                    Arc::clone(v.source()),
                    v.root_page(),
                    v.format_version(),
                    v.read_bytes_max(),
                    4,
                );
                let (mut cur, mut vals) = (v.source().cursor()?, Vec::new());
                while let Some(rec) = cur.next_record(usize::MAX)? {
                    let EntityData::Row(row) = &v.decode_base_record(&rec, usize::MAX)?.data else {
                        panic!()
                    };
                    if field_as_u64(row.get_field("ts").unwrap()) == Some(10_000_000_005) {
                        vals.push(row.get_field("value").unwrap().clone());
                    }
                }
                Ok(vals)
            })
            .unwrap()
            .unwrap();
        assert_eq!(expected, [Value::Integer(42)]);
        let pr = ProjectionRefresh::Reopen;
        let (projection, scan) =
            capture(|| verified_projection(&rt, reg, &spec, &chunks, &short, &contract, pr));
        assert_eq!(scan.projection_rows_checked, 4);
        short
            .try_with_pinned_backing(|v| {
                assert!(ht_cache::lookup_cached_fence(name, "ts", v).is_none());
                assert!(ht_cache::get_or_build_fence_for_topk(name, "ts", v, || false)?.is_none());
                Ok(())
            })
            .unwrap()
            .unwrap();
        assert!(projection.is_none());
        let rows = rt.rows(
            "SELECT value FROM short_history WHERE ts = 10000000005 ORDER BY ts DESC LIMIT 10",
        );
        assert_eq!(rows.len(), expected.len());
        assert_eq!(rows[0].get("value"), expected.first());
    }
    #[test]
    fn rechecking_a_seal_also_learns_the_physical_time_blocks() {
        let (_d, opts) = bounded_disk_opts("cold.rdb", None);
        {
            let rt = open_opts(&opts);
            create_ht(&rt, "cold", "1h");
            ht_ins(&rt, "cold", "(5,1),(2,2),(7,3),(1,4)");
            rt.seal_hypertable_chunks("cold").unwrap();
            rt.checkpoint().unwrap();
            edit_seal(&rt, "cold", |s| s.digest[0] ^= 1);
        }
        let (rt, boot) = capture(|| open_opts(&opts));
        assert_eq!(boot.projection_rows_checked, 4);
        let fence = cached_fence(&rt, "cold", "ts").unwrap();
        assert_eq!(
            (
                fence.total_rows,
                fence.blocks[0].min_ts,
                fence.blocks[0].max_ts
            ),
            (4, 1, 7)
        );
    }
    fn overflow_payload() -> String {
        let mut seed = 42_u64;
        (0..32768)
            .map(|_| char::from(b'A' + (lcg(&mut seed) >> 59) as u8))
            .collect()
    }
    #[test]
    fn cold_topk_matches_a_full_decode_and_never_caches_a_cancelled_scan() {
        let (_d, opts) = bounded_disk_opts("exact.rdb", None);
        let base = 1_799_944_463_820_000_000i64;
        {
            let rt = open_opts(&opts);
            rt.exec("CREATE HYPERTABLE exact_ns TIME_COLUMN ts_ns CHUNK_INTERVAL '1h'");
            let ov = overflow_payload();
            insert_range(&rt, "exact_ns (ts_ns,value,payload)", 1025, 205, |i| {
                let (ts, p) = (
                    base + if i == 1024 { 1 } else { i as i64 },
                    if i == 2 { ov.as_str() } else { "" },
                );
                format!("({ts},{i},'{p}')")
            });
            rt.checkpoint().unwrap();
        }
        let rt = open_opts(&opts);
        col(&rt, "exact_ns")
            .try_with_pinned_backing(|v| {
                let mut calls = 0;
                let c = ht_cache::get_or_build_fence_for_topk("exact_ns", "ts_ns", v, || {
                    calls += 1;
                    calls == 2
                })?;
                assert!(c.is_none() && calls == 2);
                assert!(ht_cache::lookup_cached_fence("exact_ns", "ts_ns", v).is_none());
                let actual =
                    ht_cache::get_or_build_fence_for_topk("exact_ns", "ts_ns", v, || false)?
                        .unwrap();
                let mut exp = ht_cache::HypertableFenceLearner::new("ts_ns");
                let mut cur = v.source().cursor()?;
                while let Some(rec) = cur.next_record(usize::MAX)? {
                    exp.observe(&v.decode_base_record(&rec, usize::MAX)?);
                }
                let exp = exp.finish(1025).unwrap();
                assert_eq!(actual.blocks, exp.blocks);
                assert_eq!(
                    actual.covers_count(1025, None),
                    exp.covers_count(1025, None)
                );
                Ok(())
            })
            .unwrap()
            .unwrap();
        let (t1, t2) = (base + 1, base + 2);
        let mut ids = u64_col(&qrows!(rt, "SELECT value FROM exact_ns WHERE ts_ns >= {t1} AND ts_ns < {t2} ORDER BY ts_ns DESC LIMIT 10"), "value");
        ids.sort_unstable();
        assert_eq!(ids, [1, 1024]);
    }
    #[test]
    fn the_first_sum_finds_the_value_types_of_an_older_seal() {
        let (_d, opts) = temp_opts("older.rdb");
        let tables = [
            ("whole", "(1,10),(2,20),(3,30),(4,40)", Value::Integer(100)),
            (
                "floats",
                "(1,1.0),(2,2.0),(3,3.0),(4,4.0)",
                Value::Float(10.0),
            ),
        ];
        let check = |rt: &Rt, exp: [Option<Svt>; 2]| {
            for ((tbl, _, sum), types) in tables.iter().zip(exp) {
                assert_eq!(proj(rt, tbl).unwrap().value_types, types);
                let sum = match (types, sum) {
                    (None, Value::Integer(n)) => Value::Float(*n as f64),
                    (_, s) => s.clone(),
                };
                for f in ["", " WHERE ts >= 1"] {
                    assert_eq!(
                        qrows!(rt, "SELECT SUM(value) AS s FROM {tbl}{f}")[0].get("s"),
                        Some(&sum)
                    );
                }
            }
        };
        let wait = |rt: &Rt, tbl: &str| {
            let dl = Instant::now() + Duration::from_secs(20);
            while proj(rt, tbl).unwrap().value_types.is_none() {
                assert!(Instant::now() < dl);
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        let known = [Some(Svt::Integers), Some(Svt::Floats)];
        {
            let rt = open_no_cache(&opts);
            for (tbl, rows, _) in &tables {
                create_ht(&rt, tbl, "1h");
                ht_ins(&rt, tbl, rows);
                assert_eq!(rt.seal_hypertable_chunks(tbl).unwrap(), 1);
            }
            rt.checkpoint().unwrap();
            check(&rt, known);
            for (tbl, ..) in &tables {
                edit_seal(&rt, tbl, |s| s.value_types = None);
            }
        }
        {
            let (rt, boot) = capture(|| open_no_cache(&opts));
            assert_eq!(boot.projection_rows_checked, 0);
            assert_eq!(
                capture(|| rt.checkpoint().unwrap())
                    .1
                    .projection_rows_checked,
                0
            );
            for (tbl, ..) in &tables {
                sql!(rt, "SELECT COUNT(*) AS n FROM {tbl}");
            }
            assert!(rt.db().hypertables().take_wanted_value_types().is_empty());
            check(&rt, [None, None]);
            wait(&rt, "whole");
            wait(&rt, "floats");
            check(&rt, known);
        }
        let (rt, boot) = capture(|| open_no_cache(&opts));
        assert_eq!(boot.projection_rows_checked, 0);
        check(&rt, known);
    }
    #[test]
    fn value_types_read_before_a_change_are_not_used_after_it() {
        const TABLE: &str = "CREATE HYPERTABLE m TIME_COLUMN ts CHUNK_INTERVAL '1h'";
        const ROW: &str = "INSERT INTO m (ts, value) VALUES (3, 0.0)";
        let changes: [(&[&str], bool, bool); 4] = [
            (&[ROW], false, false),
            (&[ROW], true, false),
            (
                &["SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('m', 3600000000000) AS n"],
                false,
                true,
            ),
            (
                &[
                    "DROP TABLE m",
                    TABLE,
                    "INSERT INTO m (ts, value) VALUES (1,1.5),(2,2.5),(3,1.0)",
                ],
                true,
                false,
            ),
        ];
        for (stmts, ckpt, same_base) in changes {
            let (_d, opts) = temp_opts("changed.rdb");
            let opts = opts.with_columnar_projection_size_floor_rows(1);
            {
                let rt = open_no_cache(&opts);
                rt.exec(TABLE);
                ht_ins(&rt, "m", "(1,10),(2,20),(3600000000001,30)");
                assert_eq!(rt.seal_hypertable_chunks("m").unwrap(), 2);
                rt.checkpoint().unwrap();
                edit_seal(&rt, "m", |s| s.value_types = None);
            }
            let check = |rt: &Rt| {
                let ask = |f: &str| {
                    qrows!(rt, "SELECT SUM(value) AS s FROM m{f}")[0]
                        .get("s")
                        .cloned()
                        .unwrap()
                };
                let (rows, dl) = (
                    ask(" WHERE value >= 0"),
                    Instant::now() + Duration::from_secs(20),
                );
                loop {
                    let blocks = ask("");
                    if blocks == rows {
                        break;
                    }
                    assert_eq!(field_as_f64(&blocks), field_as_f64(&rows));
                    assert!(matches!(blocks, Value::Float(_)) && Instant::now() < dl);
                    std::thread::sleep(Duration::from_millis(20));
                }
            };
            {
                let rt = open_no_cache(&opts);
                let (db, old, running) = (rt.db(), proj(&rt, "m").unwrap(), AtomicBool::new(false));
                assert_eq!(old.value_types, None);
                let read = || rt.sealed_value_types("m", &old, &running);
                let types = read().unwrap();
                assert_eq!(types, Svt::Integers);
                stmts.iter().for_each(|s| {
                    rt.exec(s);
                });
                if ckpt {
                    rt.seal_hypertable_chunks("m").unwrap();
                    rt.checkpoint().unwrap();
                }
                assert_eq!(read().is_some(), same_base);
                db.hypertables().remember_value_types("m", &old, types);
                db.persist_metadata().unwrap();
                check(&rt);
                rt.checkpoint().unwrap();
                check(&rt);
            }
            check(&open_no_cache(&opts));
        }
    }
    fn json_scalar(rt: &Rt, sql: &str) -> Jv {
        match rt.rows(sql)[0].get("j").unwrap() {
            Value::Text(s) => crate::serde_json::from_str(s.as_ref()).unwrap(),
            other => panic!("{sql} {other:?}"),
        }
    }
    fn served(v: &Jv) -> Option<&str> {
        v["served"].as_str()
    }
    fn jstr<'a>(v: &'a Jv, k: &str) -> Option<&'a str> {
        v[k].as_str()
    }
    fn ju64(v: &Jv, k: &str) -> u64 {
        v[k].as_u64().unwrap()
    }
    fn ar_set(rt: &Rt, k: &str, v: &str) {
        sql!(
            rt,
            "SET CONFIG runtime.timeseries.adaptive_regions.{k} = {v}"
        );
    }
    fn ar_win(rt: &Rt, args: &str) -> Jv {
        json_scalar(rt, &format!("SELECT TS_ADAPTIVE_WINDOW({args}) AS j"))
    }
    fn ar_win_s(rt: &Rt, tbl: &str, s: i64, lo: u64, hi: u64) -> Jv {
        ar_win(rt, &format!("'{tbl}','ts','series',{s},'val',{lo},{hi}"))
    }
    fn ar_stats(rt: &Rt) -> Jv {
        json_scalar(rt, "SELECT TS_ADAPTIVE_STATS() AS j")
    }
    #[test]
    fn b78_default_off_reference_mode_has_zero_slots_and_zero_shadow() {
        let rt = mem_no_cache();
        rt.exec("CREATE TABLE ts_ref (series INT, ts BIGINT, val BIGINT, user_id BIGINT)");
        for i in 0u64..120 {
            let (ts, v, u) = (B78_BASE + i * SEC_NS, (i % 17) + 1, i % 30);
            sql!(
                rt,
                "INSERT INTO ts_ref (series,ts,val,user_id) VALUES (0,{ts},{v},{u})"
            );
        }
        for step in 0u64..5 {
            let lo = B78_BASE + step * B78_STEP;
            let o = ar_win_s(&rt, "ts_ref", 0, lo, lo + B78_MIN);
            assert_eq!((served(&o), &o["shadow"]), (Some("raw"), &Jv::Null));
            assert_eq!(
                (ju64(&o, "slots"), ju64(&o, "bytes"), ju64(&o["value"], "n")),
                (0, 0, 60)
            );
        }
        let st = ar_stats(&rt);
        assert_eq!(
            (jstr(&st, "mode"), jstr(&st, "arm")),
            (Some("off"), Some("reference"))
        );
        for k in ["active_slots", "bytes_used", "shadow_checks", "hits"] {
            assert_eq!(ju64(&st, k), 0);
        }
        let hi = B78_BASE + 2 * B78_MIN;
        let cd = qrows!(rt, "SELECT COUNT(DISTINCT user_id) AS d FROM ts_ref WHERE series = 0 AND ts >= {B78_BASE} AND ts < {hi}");
        assert_eq!(cd[0].get("d"), Some(&Value::Integer(30)));
    }
    #[test]
    fn b78_admission_3_of_8_recency_2_and_explore_and_pairs_controls() {
        let rt = mem_no_cache();
        ar_set(&rt, "mode", "'opt_in'");
        ar_set(&rt, "slots", "2");
        rt.exec("CREATE TABLE ts_adm (series INT, ts BIGINT, val BIGINT)");
        for s in 0..8i64 {
            for m in 0..5u64 {
                let (ts, v) = (B78_BASE + m * B78_MIN + 5 * SEC_NS, s * 10 + m as i64 + 1);
                sql!(
                    rt,
                    "INSERT INTO ts_adm (series,ts,val) VALUES ({s},{ts},{v})"
                );
            }
        }
        for step in 0u64..8 {
            let (pair, lo) = (((step / 2) * 2) as i64, B78_BASE + step * B78_STEP);
            for s in [pair, pair + 1] {
                assert_eq!(
                    served(&ar_win_s(&rt, "ts_adm", s, lo, lo + 3 * B78_MIN)),
                    Some("raw")
                );
            }
        }
        let ps = ar_stats(&rt);
        assert_eq!((ju64(&ps, "admissions"), ju64(&ps, "hits")), (0, 0));
        rt.exec("SELECT TS_ADAPTIVE_RESET()");
        for step in 0u64..8 {
            let lo = B78_BASE + step * B78_STEP;
            for s in [0i64, 1, 2 + (step / 2) as i64] {
                let exp = if s <= 1 && step >= 2 {
                    "candidate"
                } else {
                    "raw"
                };
                assert_eq!(
                    served(&ar_win_s(&rt, "ts_adm", s, lo, lo + 3 * B78_MIN)),
                    Some(exp)
                );
            }
        }
        let st = ar_stats(&rt);
        assert_eq!((ju64(&st, "admissions"), ju64(&st, "active_slots")), (2, 2));
        assert!(ju64(&st, "hits") >= 12);
    }
    #[test]
    fn b78_steady_late_arrivals_and_mutable_corrections_exact_parity_all_three_sources() {
        const WIN: u64 = 5 * B78_MIN;
        let rt = mem_no_cache();
        rt.exec("CREATE TIMESERIES ts_native");
        create_ht(&rt, "ts_hyper", "1h");
        rt.exec("CREATE TABLE ts_mutable (id INT PRIMARY KEY, series INT, ts BIGINT, val BIGINT)");
        let mut id = 1i64;
        let mut ins_all = |ts: u64, s: i64, v: i64| {
            sql!(
                rt,
                "INSERT INTO ts_native (timestamp,metric,value) VALUES ({ts},'s{s}',{v})"
            );
            sql!(
                rt,
                "INSERT INTO ts_hyper (series,ts,val) VALUES ({s},{ts},{v})"
            );
            sql!(
                rt,
                "INSERT INTO ts_mutable (id,series,ts,val) VALUES ({id},{s},{ts},{v})"
            );
            id += 1;
        };
        for m in 0u64..6 {
            for q in 0u64..4 {
                let ts = B78_BASE + m * B78_MIN + q * B78_STEP + SEC_NS;
                for s in 0i64..2 {
                    ins_all(ts, s, m as i64 * 100 + q as i64 * 10 + s + 5);
                }
            }
        }
        let agg = |tbl: &str, vc: &str, pred: &str| {
            qrows!(rt, "SELECT COUNT(*) AS n,SUM({vc}) AS s,MIN({vc}) AS mn,MAX({vc}) AS mx,AVG({vc}) AS av FROM {tbl} WHERE {pred}")
                .into_iter()
                .next()
                .unwrap()
        };
        for mode in ["shadow", "opt_in"] {
            rt.exec("SELECT TS_ADAPTIVE_RESET()");
            ar_set(&rt, "mode", &format!("'{mode}'"));
            ar_set(&rt, "slots", "6");
            for step in 0u64..8 {
                let (lo, hi) = (B78_BASE + step * B78_STEP, B78_BASE + step * B78_STEP + WIN);
                if step == 4 {
                    ins_all(B78_BASE + 2 * B78_MIN + 3 * SEC_NS, 0, 77);
                }
                if step == 6 {
                    let (d, u, del) = if mode == "shadow" {
                        (50, 17, 19)
                    } else {
                        (25, 21, 23)
                    };
                    sql!(rt, "UPDATE ts_mutable SET val = val + {d} WHERE id = {u}");
                    sql!(rt, "DELETE FROM ts_mutable WHERE id = {del}");
                }
                let pn = format!("metric = 's0' AND timestamp >= {lo} AND timestamp < {hi}");
                let ps = format!("series = 0 AND ts >= {lo} AND ts < {hi}");
                let (rn, rh, rm) = (
                    agg("ts_native", "value", &pn),
                    agg("ts_hyper", "val", &ps),
                    agg("ts_mutable", "val", &ps),
                );
                assert_eq!((rn.get("n"), rn.get("av")), (rh.get("n"), rh.get("av")));
                for c in ["s", "mn", "mx"] {
                    assert_eq!(
                        rn.get(c).and_then(field_as_f64),
                        rh.get(c).and_then(field_as_f64)
                    );
                }
                assert!(rm.get("n").is_some());
            }
            let st = ar_stats(&rt);
            assert_eq!(ju64(&st, "shadow_divergences"), 0);
            if mode == "shadow" {
                assert!(ju64(&st, "shadow_checks") > 0 && ju64(&st, "hits") == 0);
            } else {
                for k in ["hits", "suffix_updates", "destructive_rebuilds"] {
                    assert!(ju64(&st, k) > 0);
                }
            }
        }
        let (flo, fhi) = (B78_BASE + 7 * B78_STEP, B78_BASE + 7 * B78_STEP + WIN);
        let pred = format!("series = 0 AND ts >= {flo} AND ts < {fhi}");
        let opt_in = agg("ts_mutable", "val", &pred);
        ar_set(&rt, "mode", "'off'");
        let raw = agg("ts_mutable", "val", &pred);
        for c in ["n", "s", "mn", "mx", "av"] {
            assert_eq!(opt_in.get(c), raw.get(c));
        }
    }
    #[test]
    fn b78_strict_fallback_controls_ttl_active_txn_non_integer_and_budget_eviction() {
        let rt = mem_no_cache();
        ar_set(&rt, "mode", "'opt_in'");
        ar_set(&rt, "slots", "2");
        rt.exec("CREATE TIMESERIES ts_ttl RETENTION 1h");
        sql!(
            rt,
            "INSERT INTO ts_ttl (timestamp,metric,value) VALUES ({B78_BASE},'s0',10)"
        );
        for step in 0u64..4 {
            let (lo, hi) = (
                B78_BASE + step * 10 * SEC_NS,
                B78_BASE + step * 10 * SEC_NS + 2 * B78_MIN,
            );
            let o = ar_win(
                &rt,
                &format!("'ts_ttl','timestamp','metric','s0','value',{lo},{hi}"),
            );
            assert_eq!(
                (
                    served(&o),
                    o["fallback"].as_bool(),
                    o["source_revision_confirmed"].as_bool()
                ),
                (Some("raw"), Some(true), Some(false))
            );
        }
        rt.exec("CREATE TABLE ts_tx (series INT, ts BIGINT, val BIGINT)");
        for s in 0..3i64 {
            for m in 0u64..3 {
                let (ts, v) = (B78_BASE + m * B78_MIN + SEC_NS, s + 10);
                sql!(
                    rt,
                    "INSERT INTO ts_tx (series,ts,val) VALUES ({s},{ts},{v})"
                );
            }
        }
        rt.exec("BEGIN");
        let tx = ar_win_s(&rt, "ts_tx", 0, B78_BASE, B78_BASE + 3 * B78_MIN);
        assert_eq!(
            (served(&tx), tx["fallback"].as_bool()),
            (Some("raw"), Some(true))
        );
        rt.exec("ROLLBACK");
        rt.exec("CREATE TABLE ts_float (series INT, ts BIGINT, val DOUBLE)");
        let (ts1, hi2) = (B78_BASE + SEC_NS, B78_BASE + 2 * B78_MIN);
        sql!(
            rt,
            "INSERT INTO ts_float (series,ts,val) VALUES (0,{B78_BASE},1.25),(0,{ts1},2.5)"
        );
        let flt = &qrows!(rt, "SELECT COUNT(*) AS n, SUM(val) AS s FROM ts_float WHERE series = 0 AND ts >= {B78_BASE} AND ts < {hi2}")[0];
        assert_eq!(
            (flt.get("n"), flt.get("s")),
            (Some(&Value::Integer(2)), Some(&Value::Float(3.75)))
        );
        rt.exec("SELECT TS_ADAPTIVE_RESET()");
        ar_set(&rt, "slots", "2");
        for step in 0u64..4 {
            let lo = B78_BASE + step * 5 * SEC_NS;
            for s in 0..3i64 {
                let _ = ar_win_s(&rt, "ts_tx", s, lo, lo + 3 * B78_MIN);
            }
        }
        let st2 = ar_stats(&rt);
        assert!(ju64(&st2, "active_slots") <= 2 && ju64(&st2, "evictions") >= 1);
        ar_set(&rt, "slots", "1");
        let _ = ar_win_s(&rt, "ts_tx", 0, B78_BASE, B78_BASE + 3 * B78_MIN);
        assert!(ju64(&ar_stats(&rt), "active_slots") <= 1);
    }
    #[test]
    fn b78_opt_in_dense_hll_threshold_sparse_control_and_sql_merge_eval() {
        use crate::storage::primitives::HyperLogLog;
        use crate::storage::timeseries::adaptive_regions::encode_hex_lower;
        let rt = mem_no_cache();
        for p in 4u8..=18u8 {
            let o = json_scalar(
                &rt,
                &format!("SELECT TS_HLL_MERGE_EVAL('[1,2,3,4,5]','[4,5,6,7,8]',{p}) AS j"),
            );
            assert_eq!(ju64(&o, "precision"), p as u64);
            let hex = jstr(&o, "registers_hex").unwrap();
            assert_eq!(hex.len(), (1usize << p) * 2);
            let mut exp = HyperLogLog::with_precision(p).unwrap();
            (1u64..=8).for_each(|u| exp.add_u64_decimal(u));
            assert_eq!(hex, encode_hex_lower(exp.as_bytes()));
            assert_eq!(
                (jstr(&o, "digest"), ju64(&o, "estimate")),
                (Some(exp.register_digest_hex().as_str()), exp.count())
            );
        }
        rt.exec("CREATE TABLE ts_hll (series INT, ts BIGINT, user_id BIGINT)");
        for m in 0u64..3 {
            let vals = (0u64..20)
                .map(|i| format!("(0,{},{})", B78_BASE + m * B78_MIN + i * SEC_NS, m * 15 + i))
                .collect::<Vec<_>>()
                .join(",");
            sql!(rt, "INSERT INTO ts_hll (series,ts,user_id) VALUES {vals}");
        }
        let hll = |lo: u64, hi: u64| {
            ar_win(
                &rt,
                &format!("'ts_hll','ts','series',0,'user_id',{lo},{hi},'hll'"),
            )
        };
        ar_set(&rt, "mode", "'opt_in'");
        let dis = hll(B78_BASE, B78_BASE + 3 * B78_MIN);
        assert_eq!(
            (served(&dis), dis["fallback"].as_bool()),
            (Some("raw"), Some(true))
        );
        rt.exec("SELECT TS_ADAPTIVE_RESET()");
        ar_set(&rt, "hll_enabled", "true");
        for step in 0u64..4 {
            let lo = B78_BASE + step * B78_STEP;
            assert_eq!(served(&hll(lo, lo + 2 * B78_MIN)), Some("raw"));
        }
        let sp = ar_stats(&rt);
        assert!(ju64(&sp, "hll_sparse_skips") >= 1 && ju64(&sp, "hll_hits") == 0);
        rt.exec("SELECT TS_ADAPTIVE_RESET()");
        ar_set(&rt, "hll_min_rows", "20");
        ar_set(&rt, "mode", "'shadow'");
        for step in 0u64..5 {
            let lo = B78_BASE + step * B78_STEP;
            let o = hll(lo, lo + 2 * B78_MIN);
            assert_eq!(served(&o), Some("raw"));
            if step >= 2 {
                assert_eq!(o["shadow"], o["value"]);
            }
        }
        let sh = ar_stats(&rt);
        assert!(ju64(&sh, "shadow_checks") >= 3 && ju64(&sh, "shadow_divergences") == 0);
        ar_set(&rt, "mode", "'opt_in'");
        let clo = B78_BASE + 5 * B78_STEP;
        let cand = hll(clo, clo + 2 * B78_MIN);
        assert_eq!(served(&cand), Some("candidate"));
        ar_set(&rt, "mode", "'off'");
        assert_eq!(cand["value"], hll(clo, clo + 2 * B78_MIN)["value"]);
    }
    #[test]
    fn b79b_hypertable_filtered_top10_matches_oracle_chronological_late_shuffle_ties_overlay_and_reopen(
    ) {
        let (_d, opts) = bounded_disk_opts("b79b_top10.rdb", Some(64 * 1024 * 1024));
        const BASE: i64 = TS_BASE as i64;
        let snap = ht_cache::telemetry_snapshot;
        let oracle = |rows: &[(i64, u32, i64)], dev: u32, k: usize| -> Vec<(i64, i64)> {
            let mut m: Vec<_> = rows
                .iter()
                .filter(|r| r.1 == dev)
                .map(|r| (r.0, r.2))
                .collect();
            m.sort_by(|a, b| b.0.cmp(&a.0));
            m.truncate(k);
            m
        };
        let pairs = |rt: &Rt, sql: &str| -> Vec<_> {
            rt.rows(sql)
                .iter()
                .map(|r| (val_i64(r.get("ts")), val_i64(r.get("metric_val"))))
                .collect()
        };
        let top10 = |rt: &Rt, tbl: &str, dev: u32| {
            pairs(rt, &format!("SELECT ts, metric_val FROM {tbl} WHERE device_id = {dev} ORDER BY ts DESC LIMIT 10"))
        };
        let mut chrono: Vec<_> = (0..2_600i64)
            .map(|i| (BASE + i * 1_000_000, (i % 16) as u32, i))
            .collect();
        let (mut late, mut shuf) = (chrono.clone(), chrono.clone());
        let (mut rng, mut srng) = (0x9E37_79B9_7F4A_7C15u64, 0xD1B5_4A32_D192_ED03u64);
        for i in (20..late.len()).step_by(20) {
            late.swap(i, i - (1 + (lcg(&mut rng) as usize % i.min(400))));
        }
        for i in (1..shuf.len()).rev() {
            srng = srng
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            shuf.swap(i, (srng as usize) % (i + 1));
        }
        {
            let rt = open_no_cache(&opts);
            seed_ht3(&rt, "ht_chrono", "10s", &chrono);
            seed_ht3(&rt, "ht_late", "10s", &late);
            seed_ht3(&rt, "ht_shuf", "10s", &shuf);
            let mut ties: Vec<_> = (0..1_200i64)
                .map(|i| (BASE + i * 1_000, (i % 4) as u32, i))
                .collect();
            ties[900..]
                .iter_mut()
                .for_each(|r| r.0 = BASE + 999_000_000);
            seed_ht3(&rt, "ht_ties", "10s", &ties);
            rt.checkpoint().unwrap();
            assert!(col(&rt, "ht_chrono").has_backing());
            let b0 = snap();
            for dev in 0..16u32 {
                assert_eq!(top10(&rt, "ht_chrono", dev), oracle(&chrono, dev, 10));
            }
            let a0 = snap();
            assert!(
                a0.topk_admitted > b0.topk_admitted
                    && a0.topk_blocks_skipped > b0.topk_blocks_skipped
            );
            assert!(a0.topk_early_stops > b0.topk_early_stops);
            for dev in 0..16u32 {
                assert_eq!(top10(&rt, "ht_late", dev), oracle(&late, dev, 10));
            }
            let bs = snap();
            for dev in 0..6u32 {
                assert_eq!(top10(&rt, "ht_shuf", dev), oracle(&shuf, dev, 10));
            }
            assert!(snap().topk_auto_disabled > bs.topk_auto_disabled);
            let mut exp_ties: Vec<_> = ties
                .iter()
                .filter(|r| r.1 == 1)
                .map(|r| (r.0, r.2))
                .collect();
            exp_ties.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            exp_ties.truncate(10);
            assert_eq!(pairs(&rt, "SELECT ts, metric_val FROM ht_ties WHERE device_id = 1 ORDER BY ts DESC, metric_val ASC LIMIT 10"), exp_ties);
            let slo = BASE + 2_570 * 1_000_000;
            let exp_sp: Vec<_> = chrono
                .iter()
                .filter(|r| r.1 == 3 && r.0 >= slo)
                .map(|r| (r.0, r.2))
                .rev()
                .collect();
            assert!(exp_sp.len() < 10);
            assert_eq!(pairs(&rt, &format!("SELECT ts, metric_val FROM ht_chrono WHERE device_id = 3 AND ts >= {slo} ORDER BY ts DESC LIMIT 10")), exp_sp);
            let ov_ts = BASE + 9_999_000_000;
            sql!(
                rt,
                "INSERT INTO ht_chrono (ts,device_id,metric_val) VALUES ({ov_ts},7,999999)"
            );
            chrono.push((ov_ts, 7, 999_999));
            let ov = top10(&rt, "ht_chrono", 7);
            assert!(ov == oracle(&chrono, 7, 10) && ov[0] == (ov_ts, 999_999));
            rt.checkpoint().unwrap();
        }
        let rt = open_no_cache(&opts);
        assert_eq!(top10(&rt, "ht_chrono", 7), oracle(&chrono, 7, 10));
        assert!(col(&rt, "ht_chrono").backing_is_free());
    }
    #[test]
    fn b79b_two_device_same_ts_sealed_count_negative_control() {
        let (_d, opts) = bounded_disk_opts("b79b_sealed_neg.rdb", Some(64 * 1024 * 1024));
        let rt = open_no_cache(&opts);
        create_ht(&rt, "neg_ht", "10s");
        let base = TS_BASE as i64;
        for i in 0..100i64 {
            let ts = base + i * SEC_NS as i64;
            sql!(
                rt,
                "INSERT INTO neg_ht (ts,device_id,metric_val) VALUES ({ts},1,10),({ts},2,20)"
            );
        }
        rt.checkpoint().unwrap();
        let (t1, t2) = (base + 20 * SEC_NS as i64, base + 40 * SEC_NS as i64);
        assert_eq!(
            qcnt!(
                &rt,
                "SELECT COUNT(*) AS n FROM neg_ht WHERE device_id = 1 AND ts >= {t1} AND ts < {t2}"
            ),
            20
        );
    }
    #[test]
    fn b79b_hypertable_windowed_group_by_exact_sql_parity_and_selectivity_gate() {
        let (_d, opts) = bounded_disk_opts("b79b_agg.rdb", Some(64 * 1024 * 1024));
        const BASE: i64 = TS_BASE as i64;
        let snap = ht_cache::telemetry_snapshot;
        let groups = |rt: &Rt, sql: &str| -> Vec<_> {
            let mut out: Vec<_> = rt
                .rows(sql)
                .iter()
                .map(|r| {
                    let Some(Value::Float(avg)) = r.get("avg_v") else {
                        panic!("{:?}", r.get("avg_v"))
                    };
                    let g = |k| val_i64(r.get(k));
                    (
                        g("device_id"),
                        g("n"),
                        avg.to_bits(),
                        g("min_v"),
                        g("max_v"),
                    )
                })
                .collect();
            out.sort_by_key(|t| t.0);
            out
        };
        let (t_lo, t_hi) = (BASE + SEC_NS as i64, BASE + 1_800_000_000);
        let mut rows: Vec<_> = (0..3_200i64)
            .map(|i| (BASE + i * 1_000_000, i % 16, (i * 17) % 10_000 - 5_000))
            .collect();
        rows.extend([
            (t_lo - 1, 0, 77_777),
            (t_lo, 0, 111),
            (t_hi, 0, 222),
            (t_hi + 1, 0, 88_888),
        ]);
        let oracle = |data: &[(i64, i64, i64)], lo: i64, hi: i64| -> Vec<_> {
            let mut by_dev = std::collections::BTreeMap::new();
            for &(ts, dev, val) in data {
                if (lo..=hi).contains(&ts) {
                    let e = by_dev.entry(dev).or_insert((0i64, 0.0f64, val, val));
                    (e.0, e.1, e.2, e.3) = (e.0 + 1, e.1 + val as f64, e.2.min(val), e.3.max(val));
                }
            }
            by_dev
                .into_iter()
                .map(|(d, (n, s, mn, mx))| (d, n, (s / n as f64).to_bits(), mn, mx))
                .collect()
        };
        let agg_q = |lo: i64, hi: i64| {
            format!("SELECT device_id, COUNT(*) AS n, AVG(metric_val) AS avg_v, MIN(metric_val) AS min_v, MAX(metric_val) AS max_v FROM ht_agg WHERE ts >= {lo} AND ts <= {hi} GROUP BY device_id")
        };
        let (wlo, whi) = (BASE + 100_000_000, BASE + 3_100_000_000);
        let (narrow, wide) = (agg_q(t_lo, t_hi), agg_q(wlo, whi));
        {
            let mut rt = open_no_cache(&opts);
            rt.stop_background_tasks_for_test();
            seed_ht3(&rt, "ht_agg", "10s", &rows);
            rt.exec("ALTER TABLE ht_agg SET APPEND_ONLY = false");
            sql!(
                rt,
                "DELETE FROM ht_agg WHERE ts = {t_lo} AND device_id = 0 AND metric_val = 111"
            );
            rows.retain(|&(t, d, v)| !(t == t_lo && d == 0 && v == 111));
            create_ht(&rt, "ht_mixed", "10s");
            sql!(rt, "INSERT INTO ht_mixed (ts,device_id,metric_val) VALUES ({t_lo},1,10),('not-an-int',1,20)");
            rt.checkpoint().unwrap();
            let (en, ew) = (oracle(&rows, t_lo, t_hi), oracle(&rows, wlo, whi));
            let t0 = snap();
            assert_eq!(groups(&rt, &narrow), en);
            let t1 = snap();
            assert!(t1.agg_fences_learned > t0.agg_fences_learned);
            assert_eq!(groups(&rt, &narrow), en);
            let t2 = snap();
            assert!(
                t2.agg_fence_admitted > t1.agg_fence_admitted
                    && t2.agg_blocks_skipped > t1.agg_blocks_skipped
            );
            assert_eq!(groups(&rt, &wide), ew);
            let t3 = snap();
            assert!(t3.agg_fence_rejected_selectivity > t2.agg_fence_rejected_selectivity);
            let ov_ts = t_lo + 123_456;
            sql!(
                rt,
                "INSERT INTO ht_agg (ts,device_id,metric_val) VALUES ({ov_ts},5,4242)"
            );
            rows.push((ov_ts, 5, 4242));
            assert_eq!(groups(&rt, &narrow), oracle(&rows, t_lo, t_hi));
            assert!(snap().agg_fence_admitted > t3.agg_fence_admitted);
            rt.checkpoint().unwrap();
            assert_eq!(count_of(&rt, "SELECT COUNT(*) AS n FROM ht_mixed"), 2);
        }
        let rt = open_no_cache(&opts);
        let exp = oracle(&rows, t_lo, t_hi);
        assert_eq!(groups(&rt, &narrow), exp);
        assert_eq!(groups(&rt, &narrow), exp);
        assert!(col(&rt, "ht_agg").backing_is_free());
    }
    #[test]
    fn b113_prometheus_metrics_exposes_hypertable_zone_blocks_and_projection_cache() {
        use crate::server::RedDBServer;
        let (_d, opts) = bounded_disk_opts("b113_ht_metrics.rdb", Some(64 * 1024 * 1024));
        let rt = open_no_cache(&opts);
        let s = |k: &str| -> u64 {
            let name = format!("reddb_hypertable_{k}_total");
            let resp = RedDBServer::new(rt.clone()).handle_metrics();
            assert_eq!(resp.status, 200);
            let body = String::from_utf8(resp.body.to_vec()).unwrap();
            assert!(
                body.contains(&format!("# HELP {name} "))
                    && body.contains(&format!("# TYPE {name} counter"))
            );
            let line = body
                .lines()
                .find_map(|l| l.strip_prefix(&name)?.strip_prefix(' '));
            line.unwrap_or_else(|| panic!("{name} {body}"))
                .trim()
                .parse()
                .unwrap()
        };
        create_ht(&rt, "b113_ht", "1h");
        let (base, step) = (TS_BASE as i64, SEC_NS as i64);
        insert_range(&rt, "b113_ht (ts,device_id,metric_val)", 2_048, 256, |i| {
            let (ts, d, v) = (base + (i as i64) * step, i % 16, (i % 100) + 1);
            format!("({ts},{d},{v})")
        });
        rt.checkpoint().unwrap();
        let (lo, hi) = (base + 1_024 * step, base + 1_150 * step);
        let q = format!("SELECT COUNT(*) AS n, SUM(metric_val) AS s FROM b113_ht WHERE ts >= {lo} AND ts <= {hi}");
        let (b_reb, b_hits) = (s("projection_rebuilds"), s("projection_hits"));
        let (b_tot, b_cand) = (s("zone_blocks"), s("zone_blocks_candidate"));
        assert_eq!(count_of(&rt, &q), 127);
        assert!(s("projection_rebuilds") > b_reb);
        assert_eq!(count_of(&rt, &q), 127);
        let (dt, dc) = (
            s("zone_blocks") - b_tot,
            s("zone_blocks_candidate") - b_cand,
        );
        assert!(s("projection_hits") > b_hits);
        assert!(dt >= 8 && dc > 0 && dc < dt);
    }
}
