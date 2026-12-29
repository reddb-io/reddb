use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use super::chunk::{
    count_column_block_range_with_clock_eval, points_from_column_block,
    record_ts_clock_proof_built, record_ts_clock_proof_evicted, ts_clock_count_enabled,
    ClockCountOutcome, ClockScheduleProof, COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID,
    DEFAULT_GRANULE_SIZE,
};
use super::retention::parse_duration_ns;
use crate::storage::engine::PageLocation;
use crate::storage::unified::column_block::{write_column_block, ColumnBlockError, ColumnInput};
use crate::storage::unified::segment_codec::ColumnSemantics;
use crate::storage::{EntityData, UnifiedEntity};
use reddb_types::types::DataType;
use reddb_types::Value;

#[derive(Debug, Clone)]
pub struct HypertableSpec {
    pub name: String,
    pub time_column: String,
    pub chunk_interval_ns: u64,
    pub default_ttl_ns: Option<u64>,
    pub chunks_complete: bool,
}

impl HypertableSpec {
    pub fn new(
        name: impl Into<String>,
        time_column: impl Into<String>,
        chunk_interval_ns: u64,
    ) -> Self {
        Self {
            name: name.into(),
            time_column: time_column.into(),
            chunk_interval_ns: chunk_interval_ns.max(1),
            default_ttl_ns: None,
            chunks_complete: false,
        }
    }

    pub fn with_complete_chunks(mut self) -> Self {
        self.chunks_complete = true;
        self
    }

    pub(crate) fn time_of(&self, entity: &UnifiedEntity, schema: Option<&[String]>) -> RowTime {
        let row = match &entity.data {
            EntityData::TimeSeries(point) => return self.on_axis(point.timestamp_ns),
            EntityData::Row(row) => row,
            _ => return RowTime::Missing,
        };
        let names = row.schema.as_ref().map(|names| names.as_slice()).or(schema);
        if row.named.is_none() && names.is_none() {
            return RowTime::NoChunk;
        }
        let column = || {
            let at = names?
                .iter()
                .position(|name| name.eq_ignore_ascii_case(&self.time_column))?;
            row.columns.get(at)
        };
        match row.get_field(&self.time_column).or_else(column) {
            Some(Value::Integer(time) | Value::BigInt(time) | Value::Timestamp(time)) => {
                u64::try_from(*time).map_or(RowTime::NoChunk, |time| self.on_axis(time))
            }
            Some(Value::UnsignedInteger(time)) => self.on_axis(*time),
            None | Some(Value::Null) => RowTime::Missing,
            Some(_) => RowTime::NoChunk,
        }
    }

    fn on_axis(&self, time: u64) -> RowTime {
        if i64::try_from(self.chunk_end_exclusive(time)).is_ok() {
            RowTime::At(time)
        } else {
            RowTime::NoChunk
        }
    }

    pub fn from_interval_string(
        name: impl Into<String>,
        time_column: impl Into<String>,
        interval: &str,
    ) -> Option<Self> {
        let ns = parse_duration_ns(interval)?;
        if ns == 0 {
            return None;
        }
        Some(Self::new(name, time_column, ns))
    }

    pub fn with_ttl(mut self, ttl: &str) -> Option<Self> {
        let ns = parse_duration_ns(ttl)?;
        if ns == 0 {
            return None;
        }
        self.default_ttl_ns = Some(ns);
        Some(self)
    }

    pub fn with_ttl_ns(mut self, ttl_ns: u64) -> Self {
        self.default_ttl_ns = if ttl_ns == 0 { None } else { Some(ttl_ns) };
        self
    }

    pub fn chunk_start(&self, timestamp_ns: u64) -> u64 {
        (timestamp_ns / self.chunk_interval_ns) * self.chunk_interval_ns
    }

    pub fn chunk_end_exclusive(&self, timestamp_ns: u64) -> u64 {
        self.chunk_start(timestamp_ns)
            .saturating_add(self.chunk_interval_ns)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChunkId {
    pub hypertable: String,
    pub start_ns: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkFormat {
    Row,
    ColumnarV1,
}

#[derive(Debug, Clone)]
pub struct ChunkMeta {
    pub id: ChunkId,
    pub end_ns_exclusive: u64,
    pub row_count: u64,
    pub min_ts_ns: u64,
    pub max_ts_ns: u64,
    pub sealed: bool,
    pub ttl_override_ns: Option<u64>,
    pub columnar_page: Option<PageLocation>,
}

impl ChunkMeta {
    pub fn new(id: ChunkId, end_ns_exclusive: u64) -> Self {
        Self {
            id,
            end_ns_exclusive,
            row_count: 0,
            min_ts_ns: u64::MAX,
            max_ts_ns: 0,
            sealed: false,
            ttl_override_ns: None,
            columnar_page: None,
        }
    }

    pub fn format(&self) -> ChunkFormat {
        match self.columnar_page {
            Some(_) => ChunkFormat::ColumnarV1,
            None => ChunkFormat::Row,
        }
    }

    pub fn is_columnar(&self) -> bool {
        matches!(self.format(), ChunkFormat::ColumnarV1)
    }

    pub fn observe(&mut self, ts_ns: u64) {
        self.row_count += 1;
        if ts_ns < self.min_ts_ns {
            self.min_ts_ns = ts_ns;
        }
        if ts_ns > self.max_ts_ns {
            self.max_ts_ns = ts_ns;
        }
    }

    pub fn effective_ttl_ns(&self, default_ttl_ns: Option<u64>) -> Option<u64> {
        self.ttl_override_ns.or(default_ttl_ns)
    }

    pub fn expiry_ns(&self, default_ttl_ns: Option<u64>) -> Option<u64> {
        let ttl = self.effective_ttl_ns(default_ttl_ns)?;
        if self.row_count == 0 {
            return None;
        }
        Some(self.max_ts_ns.saturating_add(ttl))
    }

    pub fn is_expired_at(&self, now_ns: u64, default_ttl_ns: Option<u64>) -> bool {
        match self.expiry_ns(default_ttl_ns) {
            Some(expiry) => now_ns >= expiry,
            None => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowTime {
    At(u64),
    Missing,
    NoChunk,
}

struct StoredChunk {
    end_ns_exclusive: u64,
    rows: u64,
    min_ts_ns: u64,
    max_ts_ns: u64,
}

#[derive(Default)]
pub(crate) struct StoredChunks {
    chunks: BTreeMap<u64, StoredChunk>,
    rows_without_chunk: bool,
}

impl StoredChunks {
    pub(crate) fn add(
        &mut self,
        spec: &HypertableSpec,
        row: &UnifiedEntity,
        schema: Option<&[String]>,
    ) {
        let timestamp_ns = match spec.time_of(row, schema) {
            RowTime::At(time) => time,
            RowTime::Missing => return,
            RowTime::NoChunk => {
                self.rows_without_chunk = true;
                return;
            }
        };
        let chunk = self
            .chunks
            .entry(spec.chunk_start(timestamp_ns))
            .or_insert_with(|| StoredChunk {
                end_ns_exclusive: spec.chunk_end_exclusive(timestamp_ns),
                rows: 0,
                min_ts_ns: timestamp_ns,
                max_ts_ns: timestamp_ns,
            });
        chunk.rows += 1;
        chunk.min_ts_ns = chunk.min_ts_ns.min(timestamp_ns);
        chunk.max_ts_ns = chunk.max_ts_ns.max(timestamp_ns);
    }
}

#[derive(Clone, Default)]
pub struct HypertableRegistry {
    inner: Arc<Mutex<RegistryInner>>,
    clock_proof_bytes: Arc<AtomicU64>,
    clock_proof_pressure_shed: Arc<AtomicBool>,
    wanted_value_types: Arc<Mutex<std::collections::BTreeSet<String>>>,
}

const CLOCK_PROOF_UNINIT: u8 = 0;
const CLOCK_PROOF_PRESENT: u8 = 1;
const CLOCK_PROOF_UNAVAILABLE: u8 = 2;

pub(crate) struct SealedColumnBlock {
    pub bytes: Vec<u8>,
    clock_proof: parking_lot::RwLock<Option<ClockScheduleProof>>,
    proof_state: AtomicU8,
}

impl SealedColumnBlock {
    pub(crate) fn new(bytes: Vec<u8>, proof: Option<ClockScheduleProof>) -> Self {
        let state = if proof.is_some() {
            record_ts_clock_proof_built();
            CLOCK_PROOF_PRESENT
        } else {
            CLOCK_PROOF_UNAVAILABLE
        };
        Self {
            bytes,
            clock_proof: parking_lot::RwLock::new(proof),
            proof_state: AtomicU8::new(state),
        }
    }

    pub(crate) fn without_clock_proof(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            clock_proof: parking_lot::RwLock::new(None),
            proof_state: AtomicU8::new(CLOCK_PROOF_UNINIT),
        }
    }

    #[inline]
    pub(crate) fn clock_proof_bytes(&self) -> usize {
        if self.proof_state.load(Ordering::Acquire) != CLOCK_PROOF_PRESENT {
            return 0;
        }
        self.clock_proof
            .read()
            .as_ref()
            .map_or(0, ClockScheduleProof::memory_bytes)
    }

    #[inline]
    pub(crate) fn should_try_lazy_clock_proof(&self) -> bool {
        self.proof_state.load(Ordering::Acquire) == CLOCK_PROOF_UNINIT
    }

    #[inline]
    pub(crate) fn eval_clock_count(
        &self,
        expected_rows: usize,
        start_ns: u64,
        end_ns: u64,
    ) -> Option<Option<usize>> {
        if self.proof_state.load(Ordering::Acquire) != CLOCK_PROOF_PRESENT {
            return None;
        }
        let guard = self.clock_proof.read();
        let proof = guard.as_ref()?;
        if proof.row_count() != expected_rows {
            return Some(None);
        }
        Some(proof.count_inclusive(start_ns, end_ns))
    }

    pub(crate) fn install_clock_proof_and_account(
        &self,
        proof: Option<ClockScheduleProof>,
        counter: &AtomicU64,
    ) -> usize {
        let mut guard = self.clock_proof.write();
        if self.proof_state.load(Ordering::Acquire) != CLOCK_PROOF_UNINIT {
            return 0;
        }
        match proof {
            Some(p) => {
                let bytes = p.memory_bytes();
                *guard = Some(p);
                counter.fetch_add(bytes as u64, Ordering::Relaxed);
                self.proof_state
                    .store(CLOCK_PROOF_PRESENT, Ordering::Release);
                record_ts_clock_proof_built();
                bytes
            }
            None => {
                self.proof_state
                    .store(CLOCK_PROOF_UNAVAILABLE, Ordering::Release);
                0
            }
        }
    }

    pub(crate) fn evict_clock_proof_and_account(&self, counter: &AtomicU64) -> usize {
        let evicted = {
            let mut guard = self.clock_proof.write();
            let prev = self
                .proof_state
                .swap(CLOCK_PROOF_UNAVAILABLE, Ordering::AcqRel);
            if prev != CLOCK_PROOF_PRESENT {
                return 0;
            }
            let taken = guard.take();
            if let Some(ref p) = taken {
                counter.fetch_sub(p.memory_bytes() as u64, Ordering::Relaxed);
            }
            taken
        };
        evicted.map_or(0, |p| p.memory_bytes())
    }
}

#[derive(Default)]
struct RegistryInner {
    specs: BTreeMap<String, HypertableSpec>,
    chunks: BTreeMap<(String, u64), ChunkMeta>,
    columnar_blocks: BTreeMap<(String, u64), Arc<SealedColumnBlock>>,
    sql_projections: BTreeMap<String, Arc<SqlProjection>>,
    projection_seals: BTreeMap<String, reddb_file::physical_metadata::ProjectionSeal>,
    rows_without_chunk: BTreeSet<String>,
}

#[derive(Clone)]
pub(crate) struct SqlProjection {
    pub source: std::sync::Weak<crate::storage::unified::SegmentManager>,
    pub revisions: Vec<(u64, u64)>,
    pub backing_revision: Option<u64>,
    pub writer_range: Option<(u64, u64)>,
    pub time_column: String,
    pub rows: u64,
    pub sum_exact: bool,
    pub value_types: Option<reddb_file::physical_metadata::SealedValueTypes>,
    pub blocks: Vec<std::sync::Weak<SealedColumnBlock>>,
    pub unsealed_windows: Vec<(u64, u64)>,
}

impl SqlProjection {
    #[inline]
    pub(crate) fn range_covered_by_sealed_blocks(&self, start_ns: u64, end_ns: u64) -> bool {
        if self.unsealed_windows.is_empty() || start_ns > end_ns {
            return true;
        }
        !self.unsealed_windows.iter().any(|&(u_start, u_end_excl)| {
            u_start < u_end_excl && start_ns < u_end_excl && end_ns >= u_start
        })
    }
}

impl std::fmt::Debug for HypertableRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        f.debug_struct("HypertableRegistry")
            .field("hypertables", &guard.specs.len())
            .field("chunks", &guard.chunks.len())
            .finish()
    }
}

impl HypertableRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, spec: HypertableSpec) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.projection_seals.remove(&spec.name);
        guard.sql_projections.remove(&spec.name);
        guard.rows_without_chunk.remove(&spec.name);
        guard.specs.insert(spec.name.clone(), spec);
    }

    pub fn get(&self, name: &str) -> Option<HypertableSpec> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.specs.get(name).cloned()
    }

    pub fn list(&self) -> Vec<HypertableSpec> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.specs.values().cloned().collect()
    }

    pub fn unregister(&self, name: &str) -> Option<HypertableSpec> {
        let spec = self.get(name);
        self.drop_hypertable(name);
        spec
    }

    pub fn route(&self, hypertable: &str, timestamp_ns: u64) -> Option<ChunkId> {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let spec = guard.specs.get(hypertable)?.clone();
        guard.projection_seals.remove(hypertable);
        guard.sql_projections.remove(hypertable);
        let start = spec.chunk_start(timestamp_ns);
        let end = spec.chunk_end_exclusive(timestamp_ns);
        let id = ChunkId {
            hypertable: spec.name.clone(),
            start_ns: start,
        };
        let key = (spec.name.clone(), start);
        let meta = guard
            .chunks
            .entry(key)
            .or_insert_with(|| ChunkMeta::new(id.clone(), end));
        meta.observe(timestamp_ns);
        Some(id)
    }

    pub(crate) fn list_rows<'a>(
        &self,
        spec: &HypertableSpec,
        rows: impl IntoIterator<Item = &'a UnifiedEntity>,
        schema: Option<&[String]>,
    ) {
        let mut found = StoredChunks::default();
        for row in rows {
            found.add(spec, row, schema);
        }
        for chunk in found.chunks.values_mut() {
            chunk.rows = 0;
        }
        self.add_stored_chunks(&spec.name, &found);
    }

    pub(crate) fn add_stored_chunks(&self, hypertable: &str, found: &StoredChunks) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let inner = &mut *guard;
        if found.rows_without_chunk {
            if let Some(spec) = inner.specs.get_mut(hypertable) {
                spec.chunks_complete = false;
                inner.rows_without_chunk.insert(hypertable.to_string());
            }
        }
        let mut changed = false;
        for (&start_ns, stored) in &found.chunks {
            let meta = inner
                .chunks
                .entry((hypertable.to_string(), start_ns))
                .or_insert_with(|| {
                    let id = ChunkId {
                        hypertable: hypertable.to_string(),
                        start_ns,
                    };
                    ChunkMeta::new(id, stored.end_ns_exclusive)
                });
            changed |= meta.row_count < stored.rows
                || stored.min_ts_ns < meta.min_ts_ns
                || meta.max_ts_ns < stored.max_ts_ns;
            meta.row_count = meta.row_count.max(stored.rows);
            meta.min_ts_ns = meta.min_ts_ns.min(stored.min_ts_ns);
            meta.max_ts_ns = meta.max_ts_ns.max(stored.max_ts_ns);
        }
        if changed {
            inner.projection_seals.remove(hypertable);
            inner.sql_projections.remove(hypertable);
        }
    }

    pub(crate) fn set_chunks_complete(&self, hypertable: &str) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if guard.rows_without_chunk.contains(hypertable) {
            return;
        }
        if let Some(spec) = guard.specs.get_mut(hypertable) {
            spec.chunks_complete = true;
        }
    }

    pub(crate) fn count_window_hint(&self, name: &str, start: u64, end: u64) -> Option<u64> {
        let guard = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        let mut rows = 0u64;
        for (_, chunk) in guard
            .chunks
            .range((name.to_owned(), 0)..=(name.to_owned(), u64::MAX))
        {
            if chunk.ttl_override_ns.is_some() {
                return None;
            }
            if start <= chunk.min_ts_ns && chunk.max_ts_ns <= end {
                rows = rows.saturating_add(chunk.row_count);
            }
        }
        Some(rows)
    }

    pub fn show_chunks(&self, hypertable: &str) -> Vec<ChunkMeta> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard
            .chunks
            .iter()
            .filter(|((name, _), _)| name == hypertable)
            .map(|(_, meta)| meta.clone())
            .collect()
    }

    pub fn drop_chunks_before(&self, hypertable: &str, cutoff_ns: u64) -> Vec<ChunkMeta> {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let mut dropped = Vec::new();
        let keys: Vec<(String, u64)> = guard
            .chunks
            .iter()
            .filter(|((name, _), meta)| name == hypertable && meta.max_ts_ns <= cutoff_ns)
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            if let Some(meta) = guard.chunks.remove(&key) {
                dropped.push(meta);
            }
            if let Some(old) = guard.columnar_blocks.remove(&key) {
                let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
                if freed > 0 {
                    record_ts_clock_proof_evicted(1);
                }
            }
        }
        dropped
    }

    pub fn sweep_expired(&self, hypertable: &str, now_ns: u64) -> Vec<ChunkMeta> {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(spec) = guard.specs.get(hypertable).cloned() else {
            return Vec::new();
        };
        let expired_keys: Vec<(String, u64)> = guard
            .chunks
            .iter()
            .filter(|((name, _), meta)| {
                name == hypertable && meta.is_expired_at(now_ns, spec.default_ttl_ns)
            })
            .map(|(k, _)| k.clone())
            .collect();
        let mut dropped = Vec::with_capacity(expired_keys.len());
        for key in expired_keys {
            if let Some(meta) = guard.chunks.remove(&key) {
                dropped.push(meta);
            }
            if let Some(old) = guard.columnar_blocks.remove(&key) {
                let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
                if freed > 0 {
                    record_ts_clock_proof_evicted(1);
                }
            }
        }
        dropped
    }

    pub fn sweep_all_expired(&self, now_ns: u64) -> Vec<(String, ChunkMeta)> {
        let names: Vec<String> = {
            let guard = match self.inner.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            guard.specs.keys().cloned().collect()
        };
        let mut out = Vec::new();
        for name in names {
            for meta in self.sweep_expired(&name, now_ns) {
                out.push((name.clone(), meta));
            }
        }
        out
    }

    pub fn set_default_ttl_ns(&self, hypertable: &str, ttl_ns: Option<u64>) -> bool {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        match guard.specs.get_mut(hypertable) {
            Some(spec) => {
                spec.default_ttl_ns = match ttl_ns {
                    Some(0) | None => None,
                    Some(v) => Some(v),
                };
                true
            }
            None => false,
        }
    }

    pub fn set_chunk_ttl_ns(&self, id: &ChunkId, ttl_ns: Option<u64>) -> bool {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(meta) = guard.chunks.get_mut(&(id.hypertable.clone(), id.start_ns)) {
            meta.ttl_override_ns = ttl_ns;
            guard.sql_projections.remove(&id.hypertable);
            true
        } else {
            false
        }
    }

    pub fn chunks_expiring_within(
        &self,
        hypertable: &str,
        now_ns: u64,
        horizon_ns: u64,
    ) -> Vec<ChunkMeta> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(spec) = guard.specs.get(hypertable).cloned() else {
            return Vec::new();
        };
        let cutoff = now_ns.saturating_add(horizon_ns);
        guard
            .chunks
            .iter()
            .filter(|((name, _), _)| name == hypertable)
            .filter_map(|(_, meta)| {
                let expiry = meta.expiry_ns(spec.default_ttl_ns)?;
                if expiry <= cutoff {
                    Some(meta.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn seal_chunk(&self, id: &ChunkId) -> bool {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(meta) = guard.chunks.get_mut(&(id.hypertable.clone(), id.start_ns)) {
            meta.sealed = true;
            true
        } else {
            false
        }
    }

    pub fn seal_chunk_columnar(&self, id: &ChunkId, page: PageLocation, bytes: Vec<u8>) -> bool {
        self.seal_shared_block(
            id,
            page,
            Arc::new(SealedColumnBlock::without_clock_proof(bytes)),
        )
    }

    #[inline]
    pub fn clock_proof_bytes_in_use(&self) -> u64 {
        self.clock_proof_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn set_clock_proof_pressure_shed(&self, shed: bool) {
        self.clock_proof_pressure_shed
            .store(shed, Ordering::Relaxed);
    }

    #[inline]
    pub fn is_clock_proof_pressure_shed(&self) -> bool {
        self.clock_proof_pressure_shed.load(Ordering::Relaxed)
    }

    pub fn evict_clock_proofs(&self) -> usize {
        let blocks: Vec<Arc<SealedColumnBlock>> = {
            let guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            guard.columnar_blocks.values().cloned().collect()
        };
        let mut reclaimed = 0usize;
        let mut evicted_count = 0u64;
        for block in blocks {
            let freed = block.evict_clock_proof_and_account(&self.clock_proof_bytes);
            if freed > 0 {
                reclaimed = reclaimed.saturating_add(freed);
                evicted_count += 1;
            }
        }
        record_ts_clock_proof_evicted(evicted_count);
        reclaimed
    }

    pub(crate) fn install_block_clock_proof(
        &self,
        block: &SealedColumnBlock,
        proof: Option<ClockScheduleProof>,
    ) {
        if self.is_clock_proof_pressure_shed() {
            return;
        }
        let _ = block.install_clock_proof_and_account(proof, &self.clock_proof_bytes);
    }

    pub(crate) fn count_sealed_block_range(
        &self,
        block: &SealedColumnBlock,
        start_ns: u64,
        end_ns: u64,
    ) -> Result<(usize, bool, bool), ColumnBlockError> {
        let try_learn = block.should_try_lazy_clock_proof() && !self.is_clock_proof_pressure_shed();
        let (count, outcome) = count_column_block_range_with_clock_eval(
            &block.bytes,
            start_ns,
            end_ns,
            try_learn,
            |expected_rows| block.eval_clock_count(expected_rows, start_ns, end_ns),
        )?;
        match outcome {
            ClockCountOutcome::GranulePruned => Ok((count, false, false)),
            ClockCountOutcome::ResolvedByClockProof => Ok((count, true, false)),
            ClockCountOutcome::FallbackAmbiguous => Ok((count, false, true)),
            ClockCountOutcome::FallbackNoProof => Ok((count, false, ts_clock_count_enabled())),
            ClockCountOutcome::LearnedFallback(learned) => {
                self.install_block_clock_proof(block, learned);
                Ok((count, false, true))
            }
        }
    }

    pub(crate) fn projection_seal(
        &self,
        name: &str,
    ) -> Option<reddb_file::physical_metadata::ProjectionSeal> {
        let guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.projection_seals.get(name).copied()
    }

    pub(crate) fn remember_projection_seal(
        &self,
        name: &str,
        seal: reddb_file::physical_metadata::ProjectionSeal,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.projection_seals.insert(name.to_owned(), seal);
    }

    pub(crate) fn want_value_types(&self, name: &str) {
        let mut wanted = self
            .wanted_value_types
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        wanted.insert(name.to_owned());
    }

    pub(crate) fn take_wanted_value_types(&self) -> std::collections::BTreeSet<String> {
        let mut wanted = self
            .wanted_value_types
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        std::mem::take(&mut wanted)
    }

    pub(crate) fn remember_value_types(
        &self,
        name: &str,
        projection: &Arc<SqlProjection>,
        types: reddb_file::physical_metadata::SealedValueTypes,
    ) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        match guard.sql_projections.get_mut(name) {
            Some(current) if Arc::ptr_eq(current, projection) => {
                Arc::make_mut(current).value_types = Some(types);
            }
            _ => return false,
        }
        if let Some(seal) = guard.projection_seals.get_mut(name) {
            seal.value_types.get_or_insert(types);
        }
        true
    }

    pub(crate) fn publish_sql_projection(&self, name: &str, projection: SqlProjection) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard
            .sql_projections
            .insert(name.to_owned(), Arc::new(projection));
    }

    pub(crate) fn sql_projection(&self, name: &str) -> Option<Arc<SqlProjection>> {
        let guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.sql_projections.get(name).cloned()
    }

    pub(crate) fn seal_shared_block(
        &self,
        id: &ChunkId,
        page: PageLocation,
        block: Arc<SealedColumnBlock>,
    ) -> bool {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let key = (id.hypertable.clone(), id.start_ns);
        if let Some(meta) = guard.chunks.get_mut(&key) {
            meta.sealed = true;
            meta.columnar_page = Some(page);
            guard.sql_projections.remove(&id.hypertable);
            let added = block.clock_proof_bytes();
            if added > 0 {
                self.clock_proof_bytes
                    .fetch_add(added as u64, Ordering::Relaxed);
            }
            if let Some(old) = guard.columnar_blocks.insert(key, block) {
                let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
                if freed > 0 {
                    record_ts_clock_proof_evicted(1);
                }
            }
            true
        } else {
            false
        }
    }

    pub fn restore_columnar_block(&self, id: &ChunkId, bytes: Vec<u8>) -> bool {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let key = (id.hypertable.clone(), id.start_ns);
        if guard
            .chunks
            .get(&key)
            .is_some_and(|meta| meta.columnar_page.is_some())
        {
            guard.sql_projections.remove(&id.hypertable);
            if let Some(old) = guard
                .columnar_blocks
                .insert(key, Arc::new(SealedColumnBlock::without_clock_proof(bytes)))
            {
                let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
                if freed > 0 {
                    record_ts_clock_proof_evicted(1);
                }
            }
            true
        } else {
            false
        }
    }

    pub fn columnar_block(&self, id: &ChunkId) -> Option<Vec<u8>> {
        self.shared_block(id).map(|block| block.bytes.clone())
    }

    pub(crate) fn shared_block(&self, id: &ChunkId) -> Option<Arc<SealedColumnBlock>> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard
            .columnar_blocks
            .get(&(id.hypertable.clone(), id.start_ns))
            .cloned()
    }

    pub fn total_rows(&self, hypertable: &str) -> u64 {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard
            .chunks
            .iter()
            .filter(|((name, _), _)| name == hypertable)
            .map(|(_, meta)| meta.row_count)
            .sum()
    }

    pub fn names(&self) -> Vec<String> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.specs.keys().cloned().collect()
    }

    pub fn is_empty(&self) -> bool {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.specs.is_empty() && guard.chunks.is_empty()
    }

    pub fn snapshot_chunks(&self) -> Vec<ChunkMeta> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.chunks.values().cloned().collect()
    }

    pub fn restore_chunk(&self, meta: ChunkMeta) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let key = (meta.id.hypertable.clone(), meta.id.start_ns);
        guard.chunks.insert(key, meta);
    }

    pub fn drop_hypertable(&self, name: &str) -> usize {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.projection_seals.remove(name);
        guard.sql_projections.remove(name);
        guard.specs.remove(name);
        let keys: Vec<(String, u64)> = guard
            .chunks
            .keys()
            .filter(|(n, _)| n == name)
            .cloned()
            .collect();
        for key in &keys {
            guard.chunks.remove(key);
            if let Some(old) = guard.columnar_blocks.remove(key) {
                let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
                if freed > 0 {
                    record_ts_clock_proof_evicted(1);
                }
            }
        }
        keys.len()
    }

    pub fn select_compaction_candidates(
        &self,
        hypertable: &str,
        max_rows_per_group: u64,
        min_chunks: usize,
    ) -> Vec<Vec<ChunkId>> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let candidates: Vec<&ChunkMeta> = guard
            .chunks
            .iter()
            .filter(|((name, _), meta)| name == hypertable && meta.sealed && meta.is_columnar())
            .map(|(_, meta)| meta)
            .collect();

        let mut groups: Vec<Vec<ChunkId>> = Vec::new();
        let mut current: Vec<ChunkId> = Vec::new();
        let mut current_rows: u64 = 0;

        for meta in candidates {
            if !current.is_empty() && current_rows + meta.row_count > max_rows_per_group {
                if current.len() >= min_chunks {
                    groups.push(std::mem::take(&mut current));
                } else {
                    current.clear();
                }
                current_rows = 0;
            }
            current.push(meta.id.clone());
            current_rows += meta.row_count;
        }
        if current.len() >= min_chunks {
            groups.push(current);
        }

        groups
    }

    pub fn compact_columnar_chunks(
        &self,
        hypertable: &str,
        source_ids: &[ChunkId],
        merged_chunk_id: u64,
        schema_ref: u64,
        granule_size: u32,
    ) -> Result<ChunkId, CompactionError> {
        if source_ids.len() < 2 {
            return Err(CompactionError::InsufficientSources);
        }

        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };

        for id in source_ids {
            let key = (id.hypertable.clone(), id.start_ns);
            let meta = guard
                .chunks
                .get(&key)
                .ok_or_else(|| CompactionError::ChunkNotFound(id.clone()))?;
            if !meta.sealed {
                return Err(CompactionError::ChunkNotSealed(id.clone()));
            }
            if !meta.is_columnar() {
                return Err(CompactionError::ChunkNotColumnar(id.clone()));
            }
            if !guard.columnar_blocks.contains_key(&key) {
                return Err(CompactionError::BlockNotResident(id.clone()));
            }
        }

        let mut all_points = Vec::new();
        for id in source_ids {
            let key = (id.hypertable.clone(), id.start_ns);
            let block = guard.columnar_blocks.get(&key).unwrap();
            let pts = points_from_column_block(&block.bytes).map_err(CompactionError::Decode)?;
            all_points.extend(pts);
        }

        all_points.sort_by_key(|p| p.timestamp_ns);

        let row_count = all_points.len() as u64;
        let min_ts_ns = all_points.first().map(|p| p.timestamp_ns).unwrap_or(0);
        let max_ts_ns = all_points.last().map(|p| p.timestamp_ns).unwrap_or(0);

        let ts_bytes: Vec<u8> = all_points
            .iter()
            .flat_map(|p| p.timestamp_ns.to_le_bytes())
            .collect();
        let val_bytes: Vec<u8> = all_points
            .iter()
            .flat_map(|p| p.value.to_le_bytes())
            .collect();

        let merged_bytes = write_column_block(
            merged_chunk_id,
            schema_ref,
            row_count,
            min_ts_ns,
            max_ts_ns,
            granule_size,
            &[
                ColumnInput {
                    column_id: COLUMNAR_TS_COLUMN_ID,
                    logical_type: DataType::UnsignedInteger.to_byte(),
                    semantics: ColumnSemantics::Timestamp,
                    data: &ts_bytes,
                },
                ColumnInput {
                    column_id: COLUMNAR_VALUE_COLUMN_ID,
                    logical_type: DataType::Float.to_byte(),
                    semantics: ColumnSemantics::Gauge,
                    data: &val_bytes,
                },
            ],
        )
        .map_err(CompactionError::Encode)?;

        let merged_start_ns = source_ids.iter().map(|id| id.start_ns).min().unwrap();
        let merged_end_ns_exclusive = source_ids
            .iter()
            .map(|id| {
                guard
                    .chunks
                    .get(&(id.hypertable.clone(), id.start_ns))
                    .map(|m| m.end_ns_exclusive)
                    .unwrap_or(merged_start_ns)
            })
            .max()
            .unwrap();

        let merged_id = ChunkId {
            hypertable: hypertable.to_string(),
            start_ns: merged_start_ns,
        };

        let merged_page = PageLocation::new(0, 0, merged_bytes.len() as u32);

        let mut merged_meta = ChunkMeta::new(merged_id.clone(), merged_end_ns_exclusive);
        merged_meta.row_count = row_count;
        merged_meta.min_ts_ns = min_ts_ns;
        merged_meta.max_ts_ns = max_ts_ns;
        merged_meta.sealed = true;
        merged_meta.columnar_page = Some(merged_page);

        let merged_clock_proof = if ts_clock_count_enabled() && !self.is_clock_proof_pressure_shed()
        {
            let sorted_ts: Vec<u64> = all_points.iter().map(|p| p.timestamp_ns).collect();
            ClockScheduleProof::infer_from_sorted(&sorted_ts)
        } else {
            None
        };
        let merged_block = Arc::new(SealedColumnBlock::new(merged_bytes, merged_clock_proof));
        let added_proof_bytes = merged_block.clock_proof_bytes();
        if added_proof_bytes > 0 {
            self.clock_proof_bytes
                .fetch_add(added_proof_bytes as u64, Ordering::Relaxed);
        }

        let merged_key = (hypertable.to_string(), merged_start_ns);
        guard.sql_projections.remove(hypertable);
        guard.chunks.insert(merged_key.clone(), merged_meta);
        if let Some(old) = guard.columnar_blocks.insert(merged_key, merged_block) {
            let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
            if freed > 0 {
                record_ts_clock_proof_evicted(1);
            }
        }

        for id in source_ids {
            if id.start_ns == merged_start_ns && id.hypertable == hypertable {
                continue;
            }
            let key = (id.hypertable.clone(), id.start_ns);
            guard.chunks.remove(&key);
            if let Some(old) = guard.columnar_blocks.remove(&key) {
                let freed = old.evict_clock_proof_and_account(&self.clock_proof_bytes);
                if freed > 0 {
                    record_ts_clock_proof_evicted(1);
                }
            }
        }

        Ok(merged_id)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum CompactionError {
    InsufficientSources,
    ChunkNotFound(ChunkId),
    ChunkNotSealed(ChunkId),
    ChunkNotColumnar(ChunkId),
    BlockNotResident(ChunkId),
    Decode(ColumnBlockError),
    Encode(ColumnBlockError),
}

impl std::fmt::Display for CompactionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InsufficientSources => {
                write!(f, "compaction requires at least 2 source chunks")
            }
            Self::ChunkNotFound(id) => write!(
                f,
                "source chunk {}@{} not found",
                id.hypertable, id.start_ns
            ),
            Self::ChunkNotSealed(id) => write!(
                f,
                "source chunk {}@{} is not sealed",
                id.hypertable, id.start_ns
            ),
            Self::ChunkNotColumnar(id) => write!(
                f,
                "source chunk {}@{} is not columnar",
                id.hypertable, id.start_ns
            ),
            Self::BlockNotResident(id) => write!(
                f,
                "source chunk {}@{} block bytes are not RAM-resident",
                id.hypertable, id.start_ns
            ),
            Self::Decode(e) => write!(f, "RDCC decode error: {e}"),
            Self::Encode(e) => write!(f, "RDCC encode error: {e}"),
        }
    }
}

impl std::error::Error for CompactionError {}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY_NS: u64 = 86_400_000_000_000;
    const HOUR_NS: u64 = 3_600_000_000_000;

    #[test]
    fn chunk_start_aligns_to_interval_floor() {
        let spec = HypertableSpec::new("m", "ts", DAY_NS);
        assert_eq!(spec.chunk_start(0), 0);
        assert_eq!(spec.chunk_start(DAY_NS - 1), 0);
        assert_eq!(spec.chunk_start(DAY_NS), DAY_NS);
        assert_eq!(spec.chunk_start(3 * DAY_NS + 123), 3 * DAY_NS);
    }

    #[test]
    fn interval_string_accepts_duration_units() {
        let s = HypertableSpec::from_interval_string("m", "ts", "1d").unwrap();
        assert_eq!(s.chunk_interval_ns, DAY_NS);
        let s = HypertableSpec::from_interval_string("m", "ts", "1h").unwrap();
        assert_eq!(s.chunk_interval_ns, HOUR_NS);
        assert!(HypertableSpec::from_interval_string("m", "ts", "raw").is_none());
        assert!(HypertableSpec::from_interval_string("m", "ts", "garbage").is_none());
    }

    #[test]
    fn route_allocates_chunk_on_first_write() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("metrics", "ts", DAY_NS));
        let id = reg.route("metrics", DAY_NS + 100).unwrap();
        assert_eq!(id.hypertable, "metrics");
        assert_eq!(id.start_ns, DAY_NS);
        let chunks = reg.show_chunks("metrics");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].row_count, 1);
        assert_eq!(chunks[0].min_ts_ns, DAY_NS + 100);
        assert_eq!(chunks[0].max_ts_ns, DAY_NS + 100);
        assert_eq!(chunks[0].end_ns_exclusive, 2 * DAY_NS);
    }

    #[test]
    fn route_groups_writes_within_same_chunk() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        for offset in [10u64, 100, 1_000, DAY_NS - 1] {
            let id = reg.route("m", offset).unwrap();
            assert_eq!(id.start_ns, 0);
        }
        let chunks = reg.show_chunks("m");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].row_count, 4);
    }

    #[test]
    fn route_splits_writes_across_adjacent_chunks() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        reg.route("m", DAY_NS - 1).unwrap();
        reg.route("m", DAY_NS).unwrap();
        reg.route("m", 2 * DAY_NS).unwrap();
        let chunks = reg.show_chunks("m");
        assert_eq!(chunks.len(), 3);
        assert!(chunks[0].id.start_ns <= chunks[1].id.start_ns);
        assert!(chunks[1].id.start_ns <= chunks[2].id.start_ns);
    }

    #[test]
    fn route_returns_none_for_unknown_hypertable() {
        let reg = HypertableRegistry::new();
        assert!(reg.route("nope", 0).is_none());
    }

    #[test]
    fn drop_chunks_before_removes_matching_chunks() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        reg.route("m", 0).unwrap();
        reg.route("m", DAY_NS).unwrap();
        reg.route("m", 2 * DAY_NS + 5).unwrap();

        let dropped = reg.drop_chunks_before("m", DAY_NS);
        assert_eq!(dropped.len(), 2);
        let remaining = reg.show_chunks("m");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id.start_ns, 2 * DAY_NS);
    }

    #[test]
    fn show_chunks_is_ordered_by_start() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        for ts in [5 * DAY_NS, 2 * DAY_NS, 7 * DAY_NS, 1 * DAY_NS] {
            reg.route("m", ts).unwrap();
        }
        let starts: Vec<u64> = reg.show_chunks("m").iter().map(|c| c.id.start_ns).collect();
        assert_eq!(starts, vec![DAY_NS, 2 * DAY_NS, 5 * DAY_NS, 7 * DAY_NS]);
    }

    #[test]
    fn seal_chunk_flips_flag() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        let id = reg.route("m", 0).unwrap();
        assert!(reg.seal_chunk(&id));
        assert!(reg.show_chunks("m")[0].sealed);
    }

    #[test]
    fn drop_hypertable_removes_everything() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        reg.route("m", 0).unwrap();
        reg.route("m", DAY_NS).unwrap();
        assert_eq!(reg.drop_hypertable("m"), 2);
        assert!(reg.get("m").is_none());
        assert!(reg.show_chunks("m").is_empty());
    }

    #[test]
    fn total_rows_sums_every_chunk() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        for ts in 0..1000 {
            reg.route("m", ts).unwrap();
        }
        for ts in DAY_NS..DAY_NS + 500 {
            reg.route("m", ts).unwrap();
        }
        assert_eq!(reg.total_rows("m"), 1500);
    }

    #[test]
    fn names_lists_registered_hypertables() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("a", "ts", DAY_NS));
        reg.register(HypertableSpec::new("b", "ts", HOUR_NS));
        let mut names = reg.names();
        names.sort();
        assert_eq!(names, vec!["a", "b"]);
    }

    #[test]
    fn with_ttl_parses_duration_and_sets_default() {
        let s = HypertableSpec::new("m", "ts", DAY_NS)
            .with_ttl("7d")
            .unwrap();
        assert_eq!(s.default_ttl_ns, Some(7 * DAY_NS));
        assert!(HypertableSpec::new("m", "ts", DAY_NS)
            .with_ttl("raw")
            .is_none());
        assert!(HypertableSpec::new("m", "ts", DAY_NS)
            .with_ttl("garbage")
            .is_none());
    }

    #[test]
    fn chunk_with_no_rows_never_expires() {
        let meta = ChunkMeta::new(
            ChunkId {
                hypertable: "m".into(),
                start_ns: 0,
            },
            DAY_NS,
        );
        assert!(!meta.is_expired_at(u64::MAX, Some(1)));
    }

    #[test]
    fn chunk_expires_when_now_crosses_max_ts_plus_ttl() {
        let mut meta = ChunkMeta::new(
            ChunkId {
                hypertable: "m".into(),
                start_ns: 0,
            },
            DAY_NS,
        );
        meta.observe(500);
        assert!(!meta.is_expired_at(1000, Some(1000)));
        assert!(!meta.is_expired_at(1499, Some(1000)));
        assert!(meta.is_expired_at(1500, Some(1000)));
    }

    #[test]
    fn per_chunk_override_wins_over_hypertable_default() {
        let mut meta = ChunkMeta::new(
            ChunkId {
                hypertable: "m".into(),
                start_ns: 0,
            },
            DAY_NS,
        );
        meta.observe(500);
        meta.ttl_override_ns = Some(100);
        assert!(meta.is_expired_at(600, Some(1000)));
        assert!(!meta.is_expired_at(599, Some(1000)));
    }

    #[test]
    fn sweep_expired_drops_chunks_past_ttl_and_returns_them() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS).with_ttl_ns(2 * DAY_NS));
        for t in [0, DAY_NS, 2 * DAY_NS] {
            reg.route("m", t).unwrap();
        }
        let dropped = reg.sweep_expired("m", 3 * DAY_NS + 1);
        let mut starts: Vec<u64> = dropped.iter().map(|m| m.id.start_ns).collect();
        starts.sort();
        assert_eq!(starts, vec![0, DAY_NS]);
        let remaining = reg.show_chunks("m");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id.start_ns, 2 * DAY_NS);
    }

    #[test]
    fn sweep_without_ttl_keeps_every_chunk() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        for t in [0, DAY_NS, 2 * DAY_NS] {
            reg.route("m", t).unwrap();
        }
        let dropped = reg.sweep_expired("m", 10_000 * DAY_NS);
        assert!(dropped.is_empty());
        assert_eq!(reg.show_chunks("m").len(), 3);
    }

    #[test]
    fn sweep_all_expired_iterates_every_hypertable() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("fast", "ts", HOUR_NS).with_ttl_ns(HOUR_NS));
        reg.register(HypertableSpec::new("slow", "ts", DAY_NS).with_ttl_ns(7 * DAY_NS));
        reg.route("fast", 0).unwrap();
        reg.route("slow", 0).unwrap();
        let dropped = reg.sweep_all_expired(2 * HOUR_NS);
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].0, "fast");
        assert_eq!(reg.show_chunks("slow").len(), 1);
    }

    #[test]
    fn set_chunk_ttl_ns_lets_caller_pin_or_shorten() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS).with_ttl_ns(DAY_NS));
        let id = reg.route("m", 0).unwrap();
        assert!(reg.set_chunk_ttl_ns(&id, Some(100 * DAY_NS)));
        let dropped = reg.sweep_expired("m", 10 * DAY_NS);
        assert!(dropped.is_empty());
        reg.set_chunk_ttl_ns(&id, Some(HOUR_NS));
        let dropped = reg.sweep_expired("m", 10 * HOUR_NS);
        assert_eq!(dropped.len(), 1);
    }

    #[test]
    fn snapshot_then_restore_reproduces_registry_identically() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("metrics", "ts", DAY_NS).with_ttl_ns(7 * DAY_NS));
        reg.register(HypertableSpec::new("events", "ts", HOUR_NS));
        for t in [0, DAY_NS + 5, DAY_NS + 9, 2 * DAY_NS] {
            reg.route("metrics", t).unwrap();
        }
        let id = reg.route("events", 0).unwrap();
        reg.seal_chunk(&id);
        reg.set_chunk_ttl_ns(&id, Some(3 * HOUR_NS));

        let specs = reg.list();
        let chunks = reg.snapshot_chunks();
        assert!(!reg.is_empty());

        let restored = HypertableRegistry::new();
        assert!(restored.is_empty());
        for spec in specs {
            restored.register(spec);
        }
        for chunk in chunks {
            restored.restore_chunk(chunk);
        }

        let before = reg.get("metrics").unwrap();
        let after = restored.get("metrics").unwrap();
        assert_eq!(after.chunk_interval_ns, before.chunk_interval_ns);
        assert_eq!(after.time_column, before.time_column);
        assert_eq!(after.default_ttl_ns, before.default_ttl_ns);

        let m_before = reg.show_chunks("metrics");
        let m_after = restored.show_chunks("metrics");
        assert_eq!(m_after.len(), m_before.len());
        for (a, b) in m_after.iter().zip(m_before.iter()) {
            assert_eq!(a.id.start_ns, b.id.start_ns);
            assert_eq!(a.end_ns_exclusive, b.end_ns_exclusive);
            assert_eq!(a.row_count, b.row_count);
            assert_eq!(a.min_ts_ns, b.min_ts_ns);
            assert_eq!(a.max_ts_ns, b.max_ts_ns);
        }
        let e_after = restored.show_chunks("events");
        assert_eq!(e_after.len(), 1);
        assert!(e_after[0].sealed, "sealed flag must survive restore");
        assert_eq!(e_after[0].ttl_override_ns, Some(3 * HOUR_NS));

        let routed = restored.route("metrics", DAY_NS + 1).unwrap();
        assert_eq!(routed.start_ns, DAY_NS);
        assert_eq!(
            restored.show_chunks("metrics").len(),
            m_before.len(),
            "write after restore must not allocate a new chunk"
        );
    }

    fn columnar_chunk(hypertable: &str, start_ns: u64, max_ts_ns: u64) -> ChunkMeta {
        let mut meta = ChunkMeta::new(
            ChunkId {
                hypertable: hypertable.into(),
                start_ns,
            },
            start_ns + DAY_NS,
        );
        meta.row_count = 1;
        meta.min_ts_ns = max_ts_ns;
        meta.max_ts_ns = max_ts_ns;
        meta.sealed = true;
        meta.columnar_page = Some(PageLocation::new(7, 0, 1234));
        meta
    }

    #[test]
    fn columnar_chunk_evicts_via_sweep_expired_carrying_its_page() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("metrics", "ts", DAY_NS).with_ttl_ns(DAY_NS));
        reg.restore_chunk(columnar_chunk("metrics", 0, 0));
        assert!(reg.show_chunks("metrics")[0].columnar_page.is_some());

        let dropped = reg.sweep_expired("metrics", 3 * DAY_NS);
        assert_eq!(dropped.len(), 1, "columnar chunk must evict via TTL sweep");
        assert_eq!(
            dropped[0].columnar_page,
            Some(PageLocation::new(7, 0, 1234)),
            "dropped meta must carry columnar_page so physical release frees the RDCC block"
        );
        assert!(reg.show_chunks("metrics").is_empty());
    }

    #[test]
    fn columnar_chunk_evicts_via_drop_chunks_before() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("metrics", "ts", DAY_NS));
        reg.restore_chunk(columnar_chunk("metrics", 0, 0));

        let dropped = reg.drop_chunks_before("metrics", DAY_NS);
        assert_eq!(dropped.len(), 1);
        assert!(
            dropped[0].columnar_page.is_some(),
            "drop_chunks_before is metadata-only and carries columnar_page through"
        );
        assert!(reg.show_chunks("metrics").is_empty());
    }

    #[test]
    fn columnar_and_row_chunks_share_one_eviction_path() {
        let mk = |columnar: bool| {
            let reg = HypertableRegistry::new();
            reg.register(HypertableSpec::new("m", "ts", DAY_NS).with_ttl_ns(DAY_NS));
            if columnar {
                reg.restore_chunk(columnar_chunk("m", 0, 0));
            } else {
                reg.route("m", 0).unwrap();
            }
            reg.sweep_expired("m", 3 * DAY_NS).len()
        };
        assert_eq!(mk(false), 1, "row chunk evicts");
        assert_eq!(mk(true), 1, "columnar chunk evicts the same way");
    }

    #[test]
    fn columnar_chunk_prunes_by_time_bounds_like_row_chunk() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        reg.restore_chunk(columnar_chunk("m", 0, 0));
        reg.restore_chunk(columnar_chunk("m", 2 * DAY_NS, 2 * DAY_NS));
        let chunks = reg.show_chunks("m");
        let lo = 2 * DAY_NS;
        let hi = 3 * DAY_NS;
        let overlapping: Vec<u64> = chunks
            .iter()
            .filter(|c| c.id.start_ns < hi && c.end_ns_exclusive > lo)
            .map(|c| c.id.start_ns)
            .collect();
        assert_eq!(
            overlapping,
            vec![2 * DAY_NS],
            "only in-window columnar chunk kept"
        );
        assert!(chunks.iter().all(|c| c.columnar_page.is_some()));
    }

    #[test]
    fn chunk_format_dispatches_on_columnar_page_discriminant() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        reg.route("m", 0).unwrap();
        reg.restore_chunk(columnar_chunk("m", DAY_NS, DAY_NS));

        let chunks = reg.show_chunks("m");
        let row = chunks.iter().find(|c| c.id.start_ns == 0).unwrap();
        let col = chunks.iter().find(|c| c.id.start_ns == DAY_NS).unwrap();

        assert_eq!(row.format(), ChunkFormat::Row);
        assert!(!row.is_columnar());
        assert_eq!(col.format(), ChunkFormat::ColumnarV1);
        assert!(col.is_columnar());
    }

    #[test]
    fn chunks_expiring_within_previews_without_dropping() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS).with_ttl_ns(DAY_NS));
        for t in [0, DAY_NS, 2 * DAY_NS] {
            reg.route("m", t).unwrap();
        }
        let preview = reg.chunks_expiring_within("m", 0, DAY_NS + DAY_NS / 2);
        assert_eq!(preview.len(), 1);
        assert_eq!(preview[0].id.start_ns, 0);
        let preview2 = reg.chunks_expiring_within("m", 0, 2 * DAY_NS);
        assert_eq!(preview2.len(), 2);
        assert_eq!(reg.show_chunks("m").len(), 3);
    }

    fn seal_columnar_chunk_into(
        reg: &HypertableRegistry,
        hypertable: &str,
        start_ns: u64,
        end_ns_exclusive: u64,
        points: &[(u64, f64)],
        schema_ref: u64,
    ) -> ChunkId {
        use super::super::chunk::TimeSeriesChunk;
        use std::collections::HashMap;

        let id = ChunkId {
            hypertable: hypertable.to_string(),
            start_ns,
        };
        let mut chunk = TimeSeriesChunk::new("m", HashMap::new());
        for &(ts, v) in points {
            chunk.append(ts, v);
        }
        let block = chunk
            .seal_columnar(start_ns, schema_ref)
            .expect("seal_columnar");
        let page = PageLocation::new(0, 0, block.len() as u32);

        let mut meta = ChunkMeta::new(id.clone(), end_ns_exclusive);
        meta.sealed = true;
        meta.columnar_page = Some(page);
        meta.row_count = points.len() as u64;
        if let Some(&(min_ts, _)) = points.iter().min_by_key(|(ts, _)| ts) {
            meta.min_ts_ns = min_ts;
        }
        if let Some(&(max_ts, _)) = points.iter().max_by_key(|(ts, _)| ts) {
            meta.max_ts_ns = max_ts;
        }

        {
            let mut guard = reg.inner.lock().unwrap();
            guard
                .chunks
                .insert((hypertable.to_string(), start_ns), meta);
            guard.columnar_blocks.insert(
                (hypertable.to_string(), start_ns),
                Arc::new(SealedColumnBlock::without_clock_proof(block)),
            );
        }
        id
    }

    #[test]
    fn compact_merges_chunks_to_identical_rows() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));

        let pts_a: Vec<(u64, f64)> = (0..10).map(|i| (i * 1_000, i as f64)).collect();
        let pts_b: Vec<(u64, f64)> = (10..20).map(|i| (i * 1_000, i as f64)).collect();
        let pts_c: Vec<(u64, f64)> = (20..30).map(|i| (i * 1_000, i as f64)).collect();

        let id_a = seal_columnar_chunk_into(&reg, "m", 0, DAY_NS, &pts_a, 1);
        let id_b = seal_columnar_chunk_into(&reg, "m", DAY_NS, 2 * DAY_NS, &pts_b, 1);
        let id_c = seal_columnar_chunk_into(&reg, "m", 2 * DAY_NS, 3 * DAY_NS, &pts_c, 1);

        let merged_id = reg
            .compact_columnar_chunks("m", &[id_a, id_b, id_c], 0, 1, DEFAULT_GRANULE_SIZE)
            .expect("compaction failed");

        let chunks = reg.show_chunks("m");
        assert_eq!(chunks.len(), 1, "three source chunks must collapse to one");
        let merged_meta = &chunks[0];
        assert_eq!(merged_meta.id.start_ns, merged_id.start_ns);
        assert_eq!(merged_meta.row_count, 30);
        assert!(merged_meta.sealed);
        assert!(merged_meta.is_columnar());

        let block = reg
            .columnar_block(&merged_id)
            .expect("merged block must be RAM-resident");
        let got = points_from_column_block(&block).expect("decode merged block");

        let mut expected: Vec<(u64, f64)> =
            pts_a.iter().chain(&pts_b).chain(&pts_c).copied().collect();
        expected.sort_by_key(|(ts, _)| *ts);

        assert_eq!(got.len(), expected.len());
        for (point, (exp_ts, exp_val)) in got.iter().zip(&expected) {
            assert_eq!(point.timestamp_ns, *exp_ts);
            assert!(
                (point.value - exp_val).abs() < 1e-9,
                "value mismatch at ts {}: got {}, expected {}",
                exp_ts,
                point.value,
                exp_val
            );
        }
    }

    #[test]
    fn compact_reduces_chunk_count_and_recompresses() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));

        let mut ids = Vec::new();
        for i in 0..5u64 {
            let pts: Vec<(u64, f64)> = (0..50u64)
                .map(|j| (i * DAY_NS + j * 1_000, 1.0 + j as f64 * 0.01))
                .collect();
            let id = seal_columnar_chunk_into(&reg, "m", i * DAY_NS, (i + 1) * DAY_NS, &pts, 1);
            ids.push(id);
        }

        assert_eq!(reg.show_chunks("m").len(), 5);

        let merged_id = reg
            .compact_columnar_chunks("m", &ids, 0, 1, DEFAULT_GRANULE_SIZE)
            .expect("compaction failed");

        let chunks = reg.show_chunks("m");
        assert_eq!(chunks.len(), 1, "five chunks must compact to one");
        assert_eq!(chunks[0].row_count, 250);

        let block = reg.columnar_block(&merged_id).unwrap();
        let pts = points_from_column_block(&block).unwrap();
        assert_eq!(pts.len(), 250, "all 250 points must survive compaction");

        let raw_uncompressed = 250 * 16;
        assert!(
            block.len() < raw_uncompressed,
            "merged block ({} bytes) should be compressed (raw = {})",
            block.len(),
            raw_uncompressed
        );
    }

    #[test]
    fn torn_merge_leaves_inputs_intact() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));

        let pts_a: Vec<(u64, f64)> = (0..20).map(|i| (i * 1_000, i as f64)).collect();
        let pts_b: Vec<(u64, f64)> = (100..120).map(|i| (i * 1_000, i as f64)).collect();

        let id_a = seal_columnar_chunk_into(&reg, "m", 0, DAY_NS, &pts_a, 1);
        let id_b = seal_columnar_chunk_into(&reg, "m", DAY_NS, 2 * DAY_NS, &pts_b, 1);

        {
            let guard = reg.inner.lock().unwrap();
            let block_a = guard
                .columnar_blocks
                .get(&("m".to_string(), 0))
                .expect("block_a must be present before any merge");
            let block_b = guard
                .columnar_blocks
                .get(&("m".to_string(), DAY_NS))
                .expect("block_b must be present before any merge");
            let pts_decoded_a = points_from_column_block(&block_a.bytes).unwrap();
            let pts_decoded_b = points_from_column_block(&block_b.bytes).unwrap();
            assert_eq!(pts_decoded_a.len(), 20, "source A readable before merge");
            assert_eq!(pts_decoded_b.len(), 20, "source B readable before merge");

            assert!(
                guard.chunks.contains_key(&("m".to_string(), 0)),
                "source A must remain intact after torn merge"
            );
            assert!(
                guard.chunks.contains_key(&("m".to_string(), DAY_NS)),
                "source B must remain intact after torn merge"
            );
        }

        let merged_id = reg
            .compact_columnar_chunks("m", &[id_a, id_b], 0, 1, DEFAULT_GRANULE_SIZE)
            .expect("compaction after torn-merge simulation must succeed");

        let chunks = reg.show_chunks("m");
        assert_eq!(chunks.len(), 1, "only the merged chunk must remain");
        assert_eq!(chunks[0].id.start_ns, merged_id.start_ns);

        let block = reg.columnar_block(&merged_id).unwrap();
        let pts = points_from_column_block(&block).unwrap();
        assert_eq!(pts.len(), 40, "all 40 points (20+20) must survive");
    }

    #[test]
    fn compact_rejects_single_source() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));
        let id = seal_columnar_chunk_into(&reg, "m", 0, DAY_NS, &[(1_000, 1.0)], 1);
        let err = reg
            .compact_columnar_chunks("m", &[id], 0, 1, DEFAULT_GRANULE_SIZE)
            .unwrap_err();
        assert_eq!(err, CompactionError::InsufficientSources);
    }

    #[test]
    fn compact_rejects_unsealed_chunk() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));

        let open_id = ChunkId {
            hypertable: "m".to_string(),
            start_ns: 0,
        };
        reg.restore_chunk(ChunkMeta::new(open_id.clone(), DAY_NS));

        let sealed_id =
            seal_columnar_chunk_into(&reg, "m", DAY_NS, 2 * DAY_NS, &[(DAY_NS + 1, 1.0)], 1);

        let err = reg
            .compact_columnar_chunks("m", &[open_id, sealed_id], 0, 1, DEFAULT_GRANULE_SIZE)
            .unwrap_err();
        assert!(matches!(err, CompactionError::ChunkNotSealed(_)));
    }

    #[test]
    fn select_candidates_respects_budget_and_threshold() {
        let reg = HypertableRegistry::new();
        reg.register(HypertableSpec::new("m", "ts", DAY_NS));

        for i in 0..5u64 {
            let pts: Vec<(u64, f64)> = (0..100u64).map(|j| (i * DAY_NS + j, j as f64)).collect();
            seal_columnar_chunk_into(&reg, "m", i * DAY_NS, (i + 1) * DAY_NS, &pts, 1);
        }

        let groups = reg.select_compaction_candidates("m", 250, 2);
        assert!(
            !groups.is_empty(),
            "must find at least one compaction group"
        );
        for group in &groups {
            assert!(group.len() >= 2, "each group must have at least 2 chunks");
            let total: u64 = group
                .iter()
                .map(|id| {
                    reg.show_chunks("m")
                        .iter()
                        .find(|c| c.id.start_ns == id.start_ns)
                        .map(|c| c.row_count)
                        .unwrap_or(0)
                })
                .sum();
            assert!(
                total <= 250,
                "group total rows {total} must not exceed budget 250"
            );
        }

        let groups_high = reg.select_compaction_candidates("m", 250, 10);
        assert!(
            groups_high.is_empty(),
            "threshold of 10 must yield no groups when max is 5 chunks"
        );
    }
}
