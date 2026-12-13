//! Hypertables — time-range-partitioned tables à la TimescaleDB.
//!
//! A hypertable is a logical collection that auto-partitions writes
//! into child chunks, each covering a fixed time interval
//! (`chunk_interval_ns`). Queries that filter by the time column
//! see the partition pruner eliminate child chunks whose bounds
//! fall outside the predicate; drops happen per-chunk so operators
//! can retain the last N days without a full-table scan.
//!
//! This module defines the **metadata + router**. The physical
//! chunk is the same [`super::chunk::TimeSeriesChunk`] the standalone
//! time-series path already uses — the hypertable layer just tracks
//! which chunk a row goes into.
//!
//! SQL surface (parsed elsewhere in the sprint):
//!
//! ```sql
//! CREATE HYPERTABLE metrics (
//!   ts    BIGINT,
//!   host  TEXT,
//!   value DOUBLE
//! ) CHUNK INTERVAL '1 day';
//!
//! SELECT drop_chunks('metrics', INTERVAL '90 days');
//! SELECT show_chunks('metrics');
//! ```

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[cfg(test)]
use super::chunk::DEFAULT_GRANULE_SIZE;
use super::chunk::{points_from_column_block, COLUMNAR_TS_COLUMN_ID, COLUMNAR_VALUE_COLUMN_ID};
use super::retention::parse_duration_ns;
use crate::storage::engine::PageLocation;
use crate::storage::unified::column_block::{write_column_block, ColumnBlockError, ColumnInput};
use crate::storage::unified::segment_codec::ColumnSemantics;
use reddb_types::types::DataType;

/// Spec declared by `CREATE HYPERTABLE`.
#[derive(Debug, Clone)]
pub struct HypertableSpec {
    pub name: String,
    /// Column name that carries the time axis (must be unix-ns BIGINT
    /// or parseable to one).
    pub time_column: String,
    /// Fixed width of a single chunk, in nanoseconds.
    pub chunk_interval_ns: u64,
    /// Default TTL applied to every new chunk when the DDL didn't
    /// request an explicit override. `None` means "no TTL — chunks
    /// live until explicit `drop_chunks` / retention policy fires".
    ///
    /// The effective expiry of a chunk is `max_ts_ns + ttl_ns`, so
    /// a chunk is safely droppable once `now_ns ≥ expiry`. That
    /// matches the contract callers already learnt from the
    /// retention daemon — partition TTL is the **declarative** way
    /// to say the same thing at CREATE time without a separate
    /// `add_retention_policy` call.
    pub default_ttl_ns: Option<u64>,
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
        }
    }

    /// Convenience: construct from a Timescale-style duration string
    /// (`"1d"`, `"1h"`, `"30m"`…).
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

    /// Builder-style: attach a default TTL. Uses the same duration
    /// grammar as `chunk_interval` (`"90d"`, `"30s"`, …).
    pub fn with_ttl(mut self, ttl: &str) -> Option<Self> {
        let ns = parse_duration_ns(ttl)?;
        if ns == 0 {
            return None;
        }
        self.default_ttl_ns = Some(ns);
        Some(self)
    }

    /// Direct setter when the TTL is already computed in ns.
    pub fn with_ttl_ns(mut self, ttl_ns: u64) -> Self {
        self.default_ttl_ns = if ttl_ns == 0 { None } else { Some(ttl_ns) };
        self
    }

    /// Align `timestamp_ns` to the chunk's floor — the chunk that
    /// row belongs to starts at this timestamp and covers
    /// `[start, start + chunk_interval_ns)`.
    pub fn chunk_start(&self, timestamp_ns: u64) -> u64 {
        (timestamp_ns / self.chunk_interval_ns) * self.chunk_interval_ns
    }

    pub fn chunk_end_exclusive(&self, timestamp_ns: u64) -> u64 {
        self.chunk_start(timestamp_ns)
            .saturating_add(self.chunk_interval_ns)
    }
}

/// Identifier of a single child chunk. Stable across restart so
/// catalog + retention can reference it unambiguously.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChunkId {
    pub hypertable: String,
    /// Chunk start (inclusive), aligned to `chunk_interval_ns`.
    pub start_ns: u64,
}

/// On-disk storage format of a chunk — the **read-bridge dispatch key**
/// (PRD #850 Phase 1, #861). After `COLUMNAR` is enabled on a collection
/// that already holds row data, pre-existing chunks stay `Row` and new
/// chunks seal `ColumnarV1`; the two coexist in the same collection and a
/// read dispatches on this discriminant — `Row` to the entity/row reader,
/// `ColumnarV1` to the RDCC column-block reader — with no mass rewrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkFormat {
    /// Legacy row-stored chunk (`columnar_page == None`): it predates the
    /// columnar seal, or sealed while the collection was non-columnar. Its
    /// rows are served from the entity/row path.
    Row,
    /// Columnar `RDCC` chunk, format version 1 (`columnar_page == Some`).
    /// Its rows decode from the recorded `ColumnBlock`.
    ColumnarV1,
}

/// Metadata tracked per child chunk. Physical storage lives in
/// `TimeSeriesChunk` keyed by `(hypertable, start_ns)`.
#[derive(Debug, Clone)]
pub struct ChunkMeta {
    pub id: ChunkId,
    pub end_ns_exclusive: u64,
    pub row_count: u64,
    pub min_ts_ns: u64,
    pub max_ts_ns: u64,
    pub sealed: bool,
    /// Optional per-chunk TTL override. `None` means "fall back to
    /// the hypertable's default TTL". Setting this lets mixed-TTL
    /// policies live inside the same hypertable — e.g. keep the
    /// current month of data forever but expire everything older
    /// than 90 days.
    pub ttl_override_ns: Option<u64>,
    /// Columnar-vs-row **migration discriminant** (PRD #850, Phase 1).
    /// `Some(loc)` → this chunk was sealed columnar; its `RDCC`
    /// [`ColumnBlock`](crate::storage::engine::PageType::ColumnBlock) lives
    /// at `loc` and reads decode the columnar form. `None` → a legacy
    /// row-stored chunk served by the entity path (read-bridge lands in
    /// #861). This MUST persist so pre-existing row-stored data is never
    /// mis-read as columnar after a restart.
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

    /// The chunk's storage format — the read-bridge dispatch key (#861).
    /// Derived from the migration discriminant `columnar_page`: a recorded
    /// RDCC `ColumnBlock` location means [`ChunkFormat::ColumnarV1`], its
    /// absence means the legacy [`ChunkFormat::Row`] form. This is the
    /// format-version gate that lets old row chunks and new columnar chunks
    /// coexist in one collection without a rewrite.
    pub fn format(&self) -> ChunkFormat {
        match self.columnar_page {
            Some(_) => ChunkFormat::ColumnarV1,
            None => ChunkFormat::Row,
        }
    }

    /// True when this chunk is stored in the columnar `RDCC` form.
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

    /// Effective TTL = per-chunk override if present, otherwise the
    /// hypertable default. `None` = the chunk has no automatic
    /// expiry.
    pub fn effective_ttl_ns(&self, default_ttl_ns: Option<u64>) -> Option<u64> {
        self.ttl_override_ns.or(default_ttl_ns)
    }

    /// Absolute epoch-ns at which the chunk becomes droppable. Uses
    /// `max_ts_ns` as the baseline — the newest row the chunk has
    /// ever accepted — so an empty chunk (no rows yet) never
    /// expires until at least one row lands.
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

/// In-memory catalog of hypertables and their chunks. Thread-safe
/// because INSERTs can land from multiple writers simultaneously.
#[derive(Clone, Default)]
pub struct HypertableRegistry {
    inner: Arc<Mutex<RegistryInner>>,
}

#[derive(Default)]
struct RegistryInner {
    specs: BTreeMap<String, HypertableSpec>,
    /// `(hypertable, start_ns)` → chunk meta. `BTreeMap` so lookups
    /// by name produce an ordered view (show_chunks must be
    /// deterministic).
    chunks: BTreeMap<(String, u64), ChunkMeta>,
    /// `(hypertable, start_ns)` → the sealed chunk's RDCC `ColumnBlock`
    /// bytes, populated by [`seal_chunk_columnar`](HypertableRegistry::seal_chunk_columnar)
    /// during seal and by [`restore_columnar_block`](HypertableRegistry::restore_columnar_block)
    /// during boot after reading the recorded engine page.
    columnar_blocks: BTreeMap<(String, u64), Vec<u8>>,
}

impl std::fmt::Debug for HypertableRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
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

    /// Register a new hypertable. Replaces the previous spec if one
    /// existed with the same name; chunks for that name are kept —
    /// the operator is assumed to know what they're doing when they
    /// redefine (e.g. widening `chunk_interval_ns`).
    pub fn register(&self, spec: HypertableSpec) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.insert(spec.name.clone(), spec);
    }

    pub fn get(&self, name: &str) -> Option<HypertableSpec> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.get(name).cloned()
    }

    pub fn list(&self) -> Vec<HypertableSpec> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.values().cloned().collect()
    }

    /// Drop a hypertable from the registry. Returns the removed spec
    /// when present, or `None` for unknown names. Callers drop the
    /// backing collection separately — this is registry housekeeping
    /// only.
    pub fn unregister(&self, name: &str) -> Option<HypertableSpec> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.remove(name)
    }

    /// Route a write: returns the `ChunkId` the row belongs in,
    /// allocating the chunk on first write. `None` when the
    /// hypertable is unknown.
    pub fn route(&self, hypertable: &str, timestamp_ns: u64) -> Option<ChunkId> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let spec = guard.specs.get(hypertable)?.clone();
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

    /// Return every chunk for `hypertable`, oldest-first.
    pub fn show_chunks(&self, hypertable: &str) -> Vec<ChunkMeta> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .chunks
            .iter()
            .filter(|((name, _), _)| name == hypertable)
            .map(|(_, meta)| meta.clone())
            .collect()
    }

    /// Drop every chunk of `hypertable` whose `max_ts_ns` is at or
    /// below `cutoff_ns`. Returns the count dropped — the physical
    /// storage release is the caller's responsibility (this module
    /// only owns the metadata).
    pub fn drop_chunks_before(&self, hypertable: &str, cutoff_ns: u64) -> Vec<ChunkMeta> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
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
        }
        dropped
    }

    /// Sweep chunks whose effective TTL has fired. A chunk is
    /// droppable when `now_ns ≥ max_ts_ns + effective_ttl_ns` — the
    /// registry hands back every removed `ChunkMeta` so the
    /// physical-storage callback can release bytes + indexes. Chunks
    /// without an effective TTL (neither per-chunk override nor
    /// hypertable default) are never touched.
    ///
    /// This is the "TTL applied at the partition level" primitive:
    /// one O(1) metadata sweep reclaims every row of every expired
    /// chunk, instead of scanning rows individually like an
    /// entity-level TTL would. Empty hypertables stay empty.
    pub fn sweep_expired(&self, hypertable: &str, now_ns: u64) -> Vec<ChunkMeta> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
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
        }
        dropped
    }

    /// Sweep every registered hypertable in one shot — the loop the
    /// retention daemon runs every cycle. Returns a flat list of
    /// `(hypertable_name, chunk_dropped)` pairs.
    pub fn sweep_all_expired(&self, now_ns: u64) -> Vec<(String, ChunkMeta)> {
        let names: Vec<String> = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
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

    /// Install / replace the hypertable-wide default TTL. `None`
    /// disables automatic expiry — chunks live until explicit
    /// `drop_chunks` / per-chunk override fires.
    pub fn set_default_ttl_ns(&self, hypertable: &str, ttl_ns: Option<u64>) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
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

    /// Override the TTL for a single chunk. Useful for "keep this
    /// specific chunk longer because it contains an incident
    /// replay" or "expire this one faster because it was filled
    /// from a backfill we're about to redo". `None` removes the
    /// override and falls back to the hypertable default.
    pub fn set_chunk_ttl_ns(&self, id: &ChunkId, ttl_ns: Option<u64>) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(meta) = guard.chunks.get_mut(&(id.hypertable.clone(), id.start_ns)) {
            meta.ttl_override_ns = ttl_ns;
            true
        } else {
            false
        }
    }

    /// Inspect the list of chunks that are *about* to expire within
    /// `horizon_ns`. Powers preview endpoints ("what will the next
    /// sweep drop?") without actually dropping anything.
    pub fn chunks_expiring_within(
        &self,
        hypertable: &str,
        now_ns: u64,
        horizon_ns: u64,
    ) -> Vec<ChunkMeta> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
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

    /// Seal a chunk — future writes to the same `start_ns` bucket
    /// will still land (open-ended), but the `sealed` flag signals
    /// the maintenance layer that the chunk can now be compressed /
    /// uploaded / migrated. Returns `true` if the chunk existed.
    pub fn seal_chunk(&self, id: &ChunkId) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(meta) = guard.chunks.get_mut(&(id.hypertable.clone(), id.start_ns)) {
            meta.sealed = true;
            true
        } else {
            false
        }
    }

    /// Seal a chunk **columnar** (PRD #850, #911): mark it sealed, record
    /// where its RDCC `ColumnBlock` lives in `ChunkMeta.columnar_page`,
    /// and stash the block `bytes` so the columnar read path can decode
    /// them. The columnar counterpart of [`seal_chunk`](Self::seal_chunk)
    /// — the production caller (`seal_chunk_with_config`'s columnar arm)
    /// hands the sealed bytes here. Returns `true` if the chunk existed.
    pub fn seal_chunk_columnar(&self, id: &ChunkId, page: PageLocation, bytes: Vec<u8>) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let key = (id.hypertable.clone(), id.start_ns);
        if let Some(meta) = guard.chunks.get_mut(&key) {
            meta.sealed = true;
            meta.columnar_page = Some(page);
            guard.columnar_blocks.insert(key, bytes);
            true
        } else {
            false
        }
    }

    /// Rehydrate a previously persisted RDCC block after boot has restored
    /// the chunk metadata and read the recorded `ColumnBlock` page.
    pub fn restore_columnar_block(&self, id: &ChunkId, bytes: Vec<u8>) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let key = (id.hypertable.clone(), id.start_ns);
        if guard
            .chunks
            .get(&key)
            .is_some_and(|meta| meta.columnar_page.is_some())
        {
            guard.columnar_blocks.insert(key, bytes);
            true
        } else {
            false
        }
    }

    /// Fetch the RDCC `ColumnBlock` bytes recorded for a columnar-sealed
    /// chunk by [`seal_chunk_columnar`](Self::seal_chunk_columnar). `None`
    /// for row-sealed chunks or chunks whose durable page could not be
    /// rehydrated.
    pub fn columnar_block(&self, id: &ChunkId) -> Option<Vec<u8>> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .columnar_blocks
            .get(&(id.hypertable.clone(), id.start_ns))
            .cloned()
    }

    /// Total row count across every chunk of `hypertable`. Used by
    /// catalog views + benchmark harnesses.
    pub fn total_rows(&self, hypertable: &str) -> u64 {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .chunks
            .iter()
            .filter(|((name, _), _)| name == hypertable)
            .map(|(_, meta)| meta.row_count)
            .sum()
    }

    /// List the hypertables the retention daemon should sweep.
    pub fn names(&self) -> Vec<String> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.keys().cloned().collect()
    }

    /// True when no hypertable is registered and no chunk is tracked.
    /// Lets the durability layer skip the persist step entirely for
    /// workloads that never declared a hypertable (zero overhead).
    pub fn is_empty(&self) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.is_empty() && guard.chunks.is_empty()
    }

    /// Snapshot every chunk across all hypertables, ordered by
    /// `(hypertable, start_ns)` so the persisted form is deterministic.
    /// Pairs with [`restore_chunk`] on boot. Specs are snapshotted via
    /// [`list`].
    pub fn snapshot_chunks(&self) -> Vec<ChunkMeta> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.chunks.values().cloned().collect()
    }

    /// Reinstate a chunk verbatim during recovery. Overwrites any
    /// existing entry for the same `(hypertable, start_ns)`.
    ///
    /// Unlike [`route`], this does **not** observe a timestamp — it
    /// restores the persisted counters (`row_count`, `min_ts_ns`,
    /// `max_ts_ns`, `sealed`, `ttl_override_ns`) exactly so the
    /// post-restart registry is identical to the pre-restart one. The
    /// caller is expected to [`register`] the owning spec first; a
    /// chunk whose hypertable has no spec is still tracked (routing
    /// falls back to the spec once it is registered), matching the
    /// pre-restart invariant that chunks outlive a missing spec only
    /// transiently.
    pub fn restore_chunk(&self, meta: ChunkMeta) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let key = (meta.id.hypertable.clone(), meta.id.start_ns);
        guard.chunks.insert(key, meta);
    }

    /// Drop the whole hypertable (spec + every chunk). Returns the
    /// number of chunks removed.
    pub fn drop_hypertable(&self, name: &str) -> usize {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.specs.remove(name);
        let keys: Vec<(String, u64)> = guard
            .chunks
            .keys()
            .filter(|(n, _)| n == name)
            .cloned()
            .collect();
        for key in &keys {
            guard.chunks.remove(key);
        }
        keys.len()
    }

    /// Select groups of small sealed columnar chunks that are candidates
    /// for compaction. Returns a list of groups; each group is a list of
    /// `ChunkId`s that together hold at most `max_rows_total` rows. Groups
    /// with fewer than `min_chunks` chunks are not returned (no-op merges).
    ///
    /// Chunks are considered in oldest-first order within each hypertable.
    /// The caller decides the merge policy (threshold sizes, timing).
    pub fn select_compaction_candidates(
        &self,
        hypertable: &str,
        max_rows_per_group: u64,
        min_chunks: usize,
    ) -> Vec<Vec<ChunkId>> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // Collect sealed columnar chunks oldest-first.
        let candidates: Vec<&ChunkMeta> = guard
            .chunks
            .iter()
            .filter(|((name, _), meta)| name == hypertable && meta.sealed && meta.is_columnar())
            .map(|(_, meta)| meta)
            .collect();

        // Greedy bin-packing: accumulate into a group until adding the next
        // chunk would exceed the row budget, then close the group.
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

    /// Merge N sealed columnar chunks into one larger sealed columnar chunk.
    ///
    /// # Crash safety
    ///
    /// The merge is computed entirely in memory before any registry state is
    /// touched. The final registry update (insert merged entry + remove source
    /// entries) happens atomically under one `Mutex` lock acquisition. If the
    /// process is killed before the lock is taken, all source chunks remain
    /// intact — no committed data is lost. A torn merge (crash mid-computation,
    /// before the atomic commit) is safe because the registry never saw the
    /// partial output.
    ///
    /// # Arguments
    ///
    /// * `hypertable` — name of the owning hypertable.
    /// * `source_ids` — the `ChunkId`s of the chunks to merge (must all be
    ///   sealed, columnar, and have their blocks RAM-resident).
    /// * `merged_chunk_id` — the `chunk_id` header field for the output RDCC
    ///   block; the caller assigns this (e.g. `min(source start_ns)` cast).
    /// * `schema_ref` — the catalog schema id written into the output header.
    /// * `granule_size` — sparse-granule-index stride for the merged block.
    ///   Pass `DEFAULT_GRANULE_SIZE` for the standard 8 192-row marks.
    ///
    /// Returns the `ChunkId` of the newly inserted merged chunk on success.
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

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        // --- Validate and collect source data (still holding the lock) ---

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

        // --- Decode all source blocks into points ---

        let mut all_points = Vec::new();
        for id in source_ids {
            let key = (id.hypertable.clone(), id.start_ns);
            let bytes = guard.columnar_blocks.get(&key).unwrap();
            let pts = points_from_column_block(bytes).map_err(CompactionError::Decode)?;
            all_points.extend(pts);
        }

        // Sort by timestamp — chunks are time-partitioned so they should not
        // overlap, but we sort anyway to guarantee the output is ordered.
        all_points.sort_by_key(|p| p.timestamp_ns);

        // --- Build the merged RDCC block ---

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

        // --- Derive merged chunk metadata ---

        // The merged chunk spans the time range of all sources.
        let merged_start_ns = source_ids.iter().map(|id| id.start_ns).min().unwrap(); // safe: source_ids.len() >= 2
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

        // Synthetic page location: page_id=0, offset=0, length=block_len.
        // Callers that write through a real Pager should instead call
        // `seal_chunk_columnar` with the returned PageLocation from the pager
        // write; this sentinel is correct for the RAM-only path used here and
        // in tests.
        let merged_page = PageLocation::new(0, 0, merged_bytes.len() as u32);

        let mut merged_meta = ChunkMeta::new(merged_id.clone(), merged_end_ns_exclusive);
        merged_meta.row_count = row_count;
        merged_meta.min_ts_ns = min_ts_ns;
        merged_meta.max_ts_ns = max_ts_ns;
        merged_meta.sealed = true;
        merged_meta.columnar_page = Some(merged_page);

        // --- Atomic commit: insert merged, remove sources ---

        let merged_key = (hypertable.to_string(), merged_start_ns);
        guard.chunks.insert(merged_key.clone(), merged_meta);
        guard.columnar_blocks.insert(merged_key, merged_bytes);

        for id in source_ids {
            // Skip if source_id == merged_id (idempotent when the first source
            // shares start_ns with the merged chunk).
            if id.start_ns == merged_start_ns && id.hypertable == hypertable {
                continue;
            }
            let key = (id.hypertable.clone(), id.start_ns);
            guard.chunks.remove(&key);
            guard.columnar_blocks.remove(&key);
        }

        Ok(merged_id)
    }
}

/// Errors returned by [`HypertableRegistry::compact_columnar_chunks`].
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CompactionError {
    /// Need at least 2 source chunks — merging 0 or 1 is a no-op.
    #[error("compaction requires at least 2 source chunks")]
    InsufficientSources,
    /// One of the source chunks does not exist in this hypertable.
    #[error("source chunk {}@{} not found", .0.hypertable, .0.start_ns)]
    ChunkNotFound(ChunkId),
    /// A source chunk is not yet sealed — only sealed chunks can be compacted.
    #[error("source chunk {}@{} is not sealed", .0.hypertable, .0.start_ns)]
    ChunkNotSealed(ChunkId),
    /// A source chunk is not in columnar form.
    #[error("source chunk {}@{} is not columnar", .0.hypertable, .0.start_ns)]
    ChunkNotColumnar(ChunkId),
    /// A source chunk's RDCC block bytes are not RAM-resident.
    #[error("source chunk {}@{} block bytes are not RAM-resident", .0.hypertable, .0.start_ns)]
    BlockNotResident(ChunkId),
    /// The RDCC block could not be decoded.
    #[error("RDCC decode error: {0}")]
    Decode(ColumnBlockError),
    /// The merged RDCC block could not be encoded.
    #[error("RDCC encode error: {0}")]
    Encode(ColumnBlockError),
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY_NS: u64 = 86_400_000_000_000;
    const HOUR_NS: u64 = 3_600_000_000_000;

    fn reg_day(name: &str, ttl: Option<u64>) -> HypertableRegistry {
        let reg = HypertableRegistry::new();
        let mut spec = HypertableSpec::new(name, "ts", DAY_NS);
        if let Some(t) = ttl {
            spec = spec.with_ttl_ns(t);
        }
        reg.register(spec);
        reg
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
        let mut meta = ChunkMeta::new(id.clone(), end_ns_exclusive);
        meta.sealed = true;
        meta.columnar_page = Some(PageLocation::new(0, 0, block.len() as u32));
        meta.row_count = points.len() as u64;
        if let Some(&(min_ts, _)) = points.iter().min_by_key(|(ts, _)| ts) {
            meta.min_ts_ns = min_ts;
        }
        if let Some(&(max_ts, _)) = points.iter().max_by_key(|(ts, _)| ts) {
            meta.max_ts_ns = max_ts;
        }
        let mut guard = reg.inner.lock().unwrap();
        guard
            .chunks
            .insert((hypertable.to_string(), start_ns), meta);
        guard
            .columnar_blocks
            .insert((hypertable.to_string(), start_ns), block);
        id
    }

    #[test]
    fn spec_alignment_interval_and_ttl_parsing() {
        let spec = HypertableSpec::new("m", "ts", DAY_NS);
        for (ts, expected) in [
            (0, 0),
            (DAY_NS - 1, 0),
            (DAY_NS, DAY_NS),
            (3 * DAY_NS + 123, 3 * DAY_NS),
        ] {
            assert_eq!(spec.chunk_start(ts), expected);
        }
        assert_eq!(
            HypertableSpec::from_interval_string("m", "ts", "1d")
                .unwrap()
                .chunk_interval_ns,
            DAY_NS
        );
        assert_eq!(
            HypertableSpec::from_interval_string("m", "ts", "1h")
                .unwrap()
                .chunk_interval_ns,
            HOUR_NS
        );
        for bad in ["raw", "garbage"] {
            assert!(HypertableSpec::from_interval_string("m", "ts", bad).is_none());
            assert!(HypertableSpec::new("m", "ts", DAY_NS)
                .with_ttl(bad)
                .is_none());
        }
        assert_eq!(
            HypertableSpec::new("m", "ts", DAY_NS)
                .with_ttl("7d")
                .unwrap()
                .default_ttl_ns,
            Some(7 * DAY_NS)
        );
    }

    #[test]
    fn routing_ordering_sealing_and_drop() {
        let reg = reg_day("metrics", None);
        assert!(reg.route("nope", 0).is_none());
        let id = reg.route("metrics", DAY_NS + 100).unwrap();
        assert_eq!((id.hypertable.as_str(), id.start_ns), ("metrics", DAY_NS));
        let c = &reg.show_chunks("metrics")[0];
        assert_eq!(
            (c.row_count, c.min_ts_ns, c.max_ts_ns, c.end_ns_exclusive),
            (1, DAY_NS + 100, DAY_NS + 100, 2 * DAY_NS)
        );

        let reg = reg_day("m", None);
        for offset in [10u64, 100, 1_000, DAY_NS - 1] {
            assert_eq!(reg.route("m", offset).unwrap().start_ns, 0);
        }
        assert_eq!(reg.show_chunks("m")[0].row_count, 4);
        reg.route("m", DAY_NS).unwrap();
        reg.route("m", 2 * DAY_NS + 5).unwrap();
        assert_eq!(reg.show_chunks("m").len(), 3);
        let dropped = reg.drop_chunks_before("m", DAY_NS);
        assert_eq!(dropped.len(), 2);
        assert_eq!(reg.show_chunks("m")[0].id.start_ns, 2 * DAY_NS);

        let reg = reg_day("m", None);
        for ts in [5 * DAY_NS, 2 * DAY_NS, 7 * DAY_NS, DAY_NS] {
            reg.route("m", ts).unwrap();
        }
        assert_eq!(
            reg.show_chunks("m")
                .iter()
                .map(|c| c.id.start_ns)
                .collect::<Vec<_>>(),
            vec![DAY_NS, 2 * DAY_NS, 5 * DAY_NS, 7 * DAY_NS]
        );
        let first = reg.route("m", 0).unwrap();
        assert!(reg.seal_chunk(&first) && reg.show_chunks("m")[0].sealed);
        assert_eq!(reg.drop_hypertable("m"), 5);
        assert!(reg.get("m").is_none() && reg.show_chunks("m").is_empty());

        let reg = reg_day("a", None);
        reg.register(HypertableSpec::new("b", "ts", HOUR_NS));
        for ts in (0..1000).chain(DAY_NS..DAY_NS + 500) {
            reg.route("a", ts).unwrap();
        }
        assert_eq!(reg.total_rows("a"), 1500);
        let mut names = reg.names();
        names.sort();
        assert_eq!(names, vec!["a", "b"]);
    }

    #[test]
    fn partition_ttl_expiry_override_and_sweeps() {
        let mut meta = ChunkMeta::new(
            ChunkId {
                hypertable: "m".into(),
                start_ns: 0,
            },
            DAY_NS,
        );
        assert!(!meta.is_expired_at(u64::MAX, Some(1)));
        meta.observe(500);
        assert!(!meta.is_expired_at(1000, Some(1000)));
        assert!(!meta.is_expired_at(1499, Some(1000)));
        assert!(meta.is_expired_at(1500, Some(1000)));
        meta.ttl_override_ns = Some(100);
        assert!(meta.is_expired_at(600, Some(1000)) && !meta.is_expired_at(599, Some(1000)));

        let reg = reg_day("m", Some(2 * DAY_NS));
        for t in [0, DAY_NS, 2 * DAY_NS] {
            reg.route("m", t).unwrap();
        }
        let mut starts: Vec<u64> = reg
            .sweep_expired("m", 3 * DAY_NS + 1)
            .iter()
            .map(|m| m.id.start_ns)
            .collect();
        starts.sort();
        assert_eq!(starts, vec![0, DAY_NS]);
        assert_eq!(reg.show_chunks("m")[0].id.start_ns, 2 * DAY_NS);

        let no_ttl = reg_day("m", None);
        for t in [0, DAY_NS, 2 * DAY_NS] {
            no_ttl.route("m", t).unwrap();
        }
        assert!(
            no_ttl.sweep_expired("m", 10_000 * DAY_NS).is_empty()
                && no_ttl.show_chunks("m").len() == 3
        );

        let multi = HypertableRegistry::new();
        multi.register(HypertableSpec::new("fast", "ts", HOUR_NS).with_ttl_ns(HOUR_NS));
        multi.register(HypertableSpec::new("slow", "ts", DAY_NS).with_ttl_ns(7 * DAY_NS));
        multi.route("fast", 0).unwrap();
        multi.route("slow", 0).unwrap();
        let dropped = multi.sweep_all_expired(2 * HOUR_NS);
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].0, "fast");
        assert_eq!(multi.show_chunks("slow").len(), 1);

        let pin = reg_day("m", Some(DAY_NS));
        let id = pin.route("m", 0).unwrap();
        assert!(pin.set_chunk_ttl_ns(&id, Some(100 * DAY_NS)));
        assert!(pin.sweep_expired("m", 10 * DAY_NS).is_empty());
        pin.set_chunk_ttl_ns(&id, Some(HOUR_NS));
        assert_eq!(pin.sweep_expired("m", 10 * HOUR_NS).len(), 1);

        let prev = reg_day("m", Some(DAY_NS));
        for t in [0, DAY_NS, 2 * DAY_NS] {
            prev.route("m", t).unwrap();
        }
        assert_eq!(
            prev.chunks_expiring_within("m", 0, DAY_NS + DAY_NS / 2)
                .len(),
            1
        );
        assert_eq!(prev.chunks_expiring_within("m", 0, 2 * DAY_NS).len(), 2);
        assert_eq!(prev.show_chunks("m").len(), 3);
    }

    #[test]
    fn snapshot_then_restore_reproduces_registry_identically() {
        let reg = reg_day("metrics", Some(7 * DAY_NS));
        reg.register(HypertableSpec::new("events", "ts", HOUR_NS));
        for t in [0, DAY_NS + 5, DAY_NS + 9, 2 * DAY_NS] {
            reg.route("metrics", t).unwrap();
        }
        let id = reg.route("events", 0).unwrap();
        reg.seal_chunk(&id);
        reg.set_chunk_ttl_ns(&id, Some(3 * HOUR_NS));

        assert!(!reg.is_empty());
        let restored = HypertableRegistry::new();
        assert!(restored.is_empty());
        for spec in reg.list() {
            restored.register(spec);
        }
        for chunk in reg.snapshot_chunks() {
            restored.restore_chunk(chunk);
        }
        let (before, after) = (
            reg.get("metrics").unwrap(),
            restored.get("metrics").unwrap(),
        );
        assert_eq!(
            (
                after.chunk_interval_ns,
                &after.time_column,
                after.default_ttl_ns
            ),
            (
                before.chunk_interval_ns,
                &before.time_column,
                before.default_ttl_ns
            )
        );
        let (m_before, m_after) = (reg.show_chunks("metrics"), restored.show_chunks("metrics"));
        assert_eq!(m_after.len(), m_before.len());
        for (a, b) in m_after.iter().zip(&m_before) {
            assert_eq!(
                (
                    a.id.start_ns,
                    a.end_ns_exclusive,
                    a.row_count,
                    a.min_ts_ns,
                    a.max_ts_ns
                ),
                (
                    b.id.start_ns,
                    b.end_ns_exclusive,
                    b.row_count,
                    b.min_ts_ns,
                    b.max_ts_ns
                )
            );
        }
        let e = &restored.show_chunks("events")[0];
        assert!(e.sealed && e.ttl_override_ns == Some(3 * HOUR_NS));
        assert_eq!(
            restored.route("metrics", DAY_NS + 1).unwrap().start_ns,
            DAY_NS
        );
        assert_eq!(restored.show_chunks("metrics").len(), m_before.len());
    }

    #[test]
    fn columnar_chunk_eviction_pruning_and_format_dispatch() {
        let reg = reg_day("metrics", Some(DAY_NS));
        reg.restore_chunk(columnar_chunk("metrics", 0, 0));
        assert!(reg.show_chunks("metrics")[0].columnar_page.is_some());
        let dropped = reg.sweep_expired("metrics", 3 * DAY_NS);
        assert_eq!(dropped.len(), 1);
        assert_eq!(
            dropped[0].columnar_page,
            Some(PageLocation::new(7, 0, 1234))
        );
        assert!(reg.show_chunks("metrics").is_empty());

        let reg2 = reg_day("metrics", None);
        reg2.restore_chunk(columnar_chunk("metrics", 0, 0));
        let dropped2 = reg2.drop_chunks_before("metrics", DAY_NS);
        assert_eq!(dropped2.len(), 1);
        assert!(dropped2[0].columnar_page.is_some() && reg2.show_chunks("metrics").is_empty());

        for columnar in [false, true] {
            let r = reg_day("m", Some(DAY_NS));
            if columnar {
                r.restore_chunk(columnar_chunk("m", 0, 0));
            } else {
                r.route("m", 0).unwrap();
            }
            assert_eq!(r.sweep_expired("m", 3 * DAY_NS).len(), 1);
        }

        let reg3 = reg_day("m", None);
        reg3.restore_chunk(columnar_chunk("m", 0, 0));
        reg3.restore_chunk(columnar_chunk("m", 2 * DAY_NS, 2 * DAY_NS));
        let chunks = reg3.show_chunks("m");
        let overlapping: Vec<u64> = chunks
            .iter()
            .filter(|c| c.id.start_ns < 3 * DAY_NS && c.end_ns_exclusive > 2 * DAY_NS)
            .map(|c| c.id.start_ns)
            .collect();
        assert_eq!(overlapping, vec![2 * DAY_NS]);
        assert!(chunks.iter().all(|c| c.columnar_page.is_some()));

        let reg4 = reg_day("m", None);
        reg4.route("m", 0).unwrap();
        reg4.restore_chunk(columnar_chunk("m", DAY_NS, DAY_NS));
        let chunks = reg4.show_chunks("m");
        let row = chunks.iter().find(|c| c.id.start_ns == 0).unwrap();
        let col = chunks.iter().find(|c| c.id.start_ns == DAY_NS).unwrap();
        assert_eq!((row.format(), row.is_columnar()), (ChunkFormat::Row, false));
        assert_eq!(
            (col.format(), col.is_columnar()),
            (ChunkFormat::ColumnarV1, true)
        );
    }

    #[test]
    fn compact_merges_recompresses_and_handles_torn_merge() {
        let reg = reg_day("m", None);
        let pts: Vec<Vec<(u64, f64)>> = [0..10u64, 10..20, 20..30]
            .into_iter()
            .map(|r| r.map(|i| (i * 1_000, i as f64)).collect())
            .collect();
        let ids: Vec<_> = pts
            .iter()
            .enumerate()
            .map(|(i, p)| {
                seal_columnar_chunk_into(
                    &reg,
                    "m",
                    i as u64 * DAY_NS,
                    (i as u64 + 1) * DAY_NS,
                    p,
                    1,
                )
            })
            .collect();
        let merged_id = reg
            .compact_columnar_chunks("m", &ids, 0, 1, DEFAULT_GRANULE_SIZE)
            .expect("compaction");
        let chunks = reg.show_chunks("m");
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            (
                chunks[0].id.start_ns,
                chunks[0].row_count,
                chunks[0].sealed,
                chunks[0].is_columnar()
            ),
            (merged_id.start_ns, 30, true, true)
        );
        let got = points_from_column_block(&reg.columnar_block(&merged_id).unwrap()).unwrap();
        let mut expected: Vec<_> = pts.iter().flatten().copied().collect();
        expected.sort_by_key(|(ts, _)| *ts);
        assert_eq!(got.len(), expected.len());
        for (p, (ets, ev)) in got.iter().zip(&expected) {
            assert_eq!(p.timestamp_ns, *ets);
            assert!((p.value - ev).abs() < 1e-9);
        }

        let reg2 = reg_day("m", None);
        let ids2: Vec<_> = (0..5u64)
            .map(|i| {
                let p: Vec<_> = (0..50u64)
                    .map(|j| (i * DAY_NS + j * 1_000, 1.0 + j as f64 * 0.01))
                    .collect();
                seal_columnar_chunk_into(&reg2, "m", i * DAY_NS, (i + 1) * DAY_NS, &p, 1)
            })
            .collect();
        assert_eq!(reg2.show_chunks("m").len(), 5);
        let merged2 = reg2
            .compact_columnar_chunks("m", &ids2, 0, 1, DEFAULT_GRANULE_SIZE)
            .unwrap();
        assert_eq!(
            (
                reg2.show_chunks("m").len(),
                reg2.show_chunks("m")[0].row_count
            ),
            (1, 250)
        );
        let block2 = reg2.columnar_block(&merged2).unwrap();
        assert_eq!(points_from_column_block(&block2).unwrap().len(), 250);
        assert!(block2.len() < 250 * 16);

        let reg3 = reg_day("m", None);
        let pa: Vec<_> = (0..20).map(|i| (i * 1_000, i as f64)).collect();
        let pb: Vec<_> = (100..120).map(|i| (i * 1_000, i as f64)).collect();
        let id_a = seal_columnar_chunk_into(&reg3, "m", 0, DAY_NS, &pa, 1);
        let id_b = seal_columnar_chunk_into(&reg3, "m", DAY_NS, 2 * DAY_NS, &pb, 1);
        {
            let guard = reg3.inner.lock().unwrap();
            assert_eq!(
                points_from_column_block(guard.columnar_blocks.get(&("m".to_string(), 0)).unwrap())
                    .unwrap()
                    .len(),
                20
            );
            assert_eq!(
                points_from_column_block(
                    guard
                        .columnar_blocks
                        .get(&("m".to_string(), DAY_NS))
                        .unwrap()
                )
                .unwrap()
                .len(),
                20
            );
            assert!(
                guard.chunks.contains_key(&("m".to_string(), 0))
                    && guard.chunks.contains_key(&("m".to_string(), DAY_NS))
            );
        }
        let merged3 = reg3
            .compact_columnar_chunks("m", &[id_a, id_b], 0, 1, DEFAULT_GRANULE_SIZE)
            .unwrap();
        assert_eq!(reg3.show_chunks("m").len(), 1);
        assert_eq!(
            points_from_column_block(&reg3.columnar_block(&merged3).unwrap())
                .unwrap()
                .len(),
            40
        );
    }

    #[test]
    fn compact_guards_and_candidate_selection() {
        let reg = reg_day("m", None);
        let id = seal_columnar_chunk_into(&reg, "m", 0, DAY_NS, &[(1_000, 1.0)], 1);
        assert_eq!(
            reg.compact_columnar_chunks("m", &[id], 0, 1, DEFAULT_GRANULE_SIZE)
                .unwrap_err(),
            CompactionError::InsufficientSources
        );

        let reg2 = reg_day("m", None);
        let open_id = ChunkId {
            hypertable: "m".to_string(),
            start_ns: 0,
        };
        reg2.restore_chunk(ChunkMeta::new(open_id.clone(), DAY_NS));
        let sealed_id =
            seal_columnar_chunk_into(&reg2, "m", DAY_NS, 2 * DAY_NS, &[(DAY_NS + 1, 1.0)], 1);
        assert!(matches!(
            reg2.compact_columnar_chunks("m", &[open_id, sealed_id], 0, 1, DEFAULT_GRANULE_SIZE)
                .unwrap_err(),
            CompactionError::ChunkNotSealed(_)
        ));

        let reg3 = reg_day("m", None);
        for i in 0..5u64 {
            let pts: Vec<_> = (0..100u64).map(|j| (i * DAY_NS + j, j as f64)).collect();
            seal_columnar_chunk_into(&reg3, "m", i * DAY_NS, (i + 1) * DAY_NS, &pts, 1);
        }
        let groups = reg3.select_compaction_candidates("m", 250, 2);
        assert!(!groups.is_empty());
        let all = reg3.show_chunks("m");
        for group in &groups {
            assert!(group.len() >= 2);
            let total: u64 = group
                .iter()
                .map(|id| {
                    all.iter()
                        .find(|c| c.id.start_ns == id.start_ns)
                        .map(|c| c.row_count)
                        .unwrap_or(0)
                })
                .sum();
            assert!(total <= 250);
        }
        assert!(reg3.select_compaction_candidates("m", 250, 10).is_empty());
    }
}
