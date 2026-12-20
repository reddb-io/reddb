//! Unified disposable `64 KiB` elastic slab pool (`M-14` Stage 3).
//!
//! Provides a single shared budget and reusable flat `64 KiB` byte-slab pool
//! across disposable model accelerators (SQL projections, document planes,
//! KV locators, graph adjacency, vector blocks, time-series summaries, geo
//! envelopes, and queue directories), governed by [`MemoryAccounting`]'s
//! authoritative admission ledger.
//!
//! # Production Invariants
//! 1. **Zero overhead on edge/serverless profiles**: disabled (`0 B` cap) on
//!    Serverless, budgets `<= 256 MiB`, non-64-bit targets, or when
//!    `REDDB_DISABLE_ELASTIC_SLAB_POOL=1` is set.
//! 2. **Charge before allocation, exact-once release**: every live tile,
//!    free-list tile, retired/pinned tile, metadata overhead, scratch buffer,
//!    and replacement buffer is reserved in [`MemoryAccounting`] *before* heap
//!    allocation and released *exactly once* on drop or allocation failure.
//! 3. **Cross-boundary wipe**: recycled buffers transferred across distinct
//!    security/tenant boundaries are zero-filled before reuse.
//! 4. **Pinned-reader safety & bounded collection**: retired tiles stay
//!    charged while pinned by active readers, never mutate while published,
//!    and drain in bounded batches (returning exclusively owned interior pages
//!    via PMD-safe `pagegive` on Linux before deallocation).
//! 5. **Adaptive headroom & immediate pressure yield**: starts at a
//!    conservative initial cap (`1/64` of budget, floor `16 MiB` capped by the
//!    profile ceiling), grows smoothly after observed reuse on clean pressure
//!    samples, and freezes/drains immediately when memory pressure or the
//!    hardware governor requests trimming.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;

use crate::storage::memory_pools::MemoryAccounting;

/// Fixed flat payload size of every reusable elastic tile (`64 KiB`).
pub const ELASTIC_TILE_BYTES: usize = 65_536;

/// Conservative per-tile bookkeeping overhead charged alongside every tile
/// (`Arc` control block + `Vec` header + `VecDeque` slot + internal flags).
pub const ELASTIC_TILE_METADATA_BYTES: u64 = 128;

/// Total authoritative admission ledger charge per allocated tile.
pub const ELASTIC_TILE_CHARGE_BYTES: u64 = ELASTIC_TILE_BYTES as u64 + ELASTIC_TILE_METADATA_BYTES;

/// Minimum process memory budget required before enabling the elastic slab
/// tier (`> 256 MiB` so `128 MiB` / `256 MiB` edge and serverless profiles
/// strictly stay at `0 B`).
pub const ELASTIC_SLAB_MIN_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// Maximum ceiling for the elastic acceleration pool on large hosts (`2 GiB`).
pub const ELASTIC_SLAB_HARD_MAX_CAP_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Initial soft-cap floor on enabled profiles (`16 MiB`, clamped by max cap).
const ELASTIC_INITIAL_CAP_FLOOR_BYTES: u64 = 16 * 1024 * 1024;

/// Minimum clean pressure samples before allowing one smooth step of elastic
/// soft-cap growth when reuse has been observed.
const CLEAN_SAMPLES_FOR_GROWTH: u32 = 2;

/// Default maximum retired tiles probed per bounded collection pass.
pub const DEFAULT_COLLECT_PROBES: usize = 64;

/// Maximum unpinned tiles disposed synchronously on a foreground request
/// thread during [`ElasticSlabPool::retire_tiles`] (`512 KiB`). Any excess
/// tiles above this cap are queued onto `retired` in O(1) and drained
/// incrementally off the foreground path by background collection.
const FOREGROUND_INLINE_DISPOSE_MAX_TILES: usize = 8;

/// Environment rollback switch disabling the unified elastic slab pool and
/// all derived accelerators backed by it (`1 | true | yes | on`).
pub const DISABLE_ELASTIC_SLAB_POOL_ENV: &str = "REDDB_DISABLE_ELASTIC_SLAB_POOL";

static ELASTIC_ENV_ENABLED: OnceLock<bool> = OnceLock::new();
/// Test-only runtime override (`0` = follow env, `1` = force disabled, `2` = force enabled).
static ELASTIC_OVERRIDE: AtomicU8 = AtomicU8::new(0);

/// Returns whether the elastic slab pool feature flag is enabled globally.
#[inline]
pub fn elastic_slab_pool_feature_enabled() -> bool {
    if usize::BITS < 64 {
        return false;
    }
    match ELASTIC_OVERRIDE.load(Ordering::Relaxed) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    *ELASTIC_ENV_ENABLED.get_or_init(|| {
        !std::env::var(DISABLE_ELASTIC_SLAB_POOL_ENV)
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

/// Security / model boundary identifier attached to every rented tile.
///
/// Reusing a recycled buffer across differing boundaries guarantees a full
/// zero-wipe before the buffer is returned to the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ElasticBoundaryTag {
    pub model: ElasticModelKind,
    pub scope_hash: u64,
}

impl ElasticBoundaryTag {
    #[inline]
    pub const fn new(model: ElasticModelKind, scope_hash: u64) -> Self {
        Self { model, scope_hash }
    }
}

/// Model subsystem tagging for cross-model elastic slab sharing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ElasticModelKind {
    Sql = 1,
    Document = 2,
    Kv = 3,
    Graph = 4,
    Vector = 5,
    TimeSeries = 6,
    Geo = 7,
    Queue = 8,
}

/// Compute the maximum elastic acceleration cap for a resolved process budget.
///
/// - `<= 256 MiB`, non-64-bit, or non-borrowing profiles (Serverless): `0 B`.
/// - `> 256 MiB .. < 1 GiB`: `budget / 32` (e.g. `16 MiB` at `512 MiB`).
/// - `1 GiB .. < 4 GiB`: `budget / 16` (e.g. `64 MiB` at `1 GiB`, `128 MiB` at `2 GiB`).
/// - `>= 4 GiB`: `budget / 8` capped at `2 GiB` (e.g. `512 MiB` at `4 GiB`, `1 GiB` at `8 GiB`).
pub fn compute_elastic_max_cap_bytes(budget_bytes: u64, elastic_borrowing_enabled: bool) -> u64 {
    if !elastic_slab_pool_feature_enabled()
        || !elastic_borrowing_enabled
        || budget_bytes <= ELASTIC_SLAB_MIN_BUDGET_BYTES
    {
        return 0;
    }
    const GIB: u64 = 1024 * 1024 * 1024;
    let raw = if budget_bytes < GIB {
        budget_bytes / 32
    } else if budget_bytes < 4 * GIB {
        budget_bytes / 16
    } else {
        budget_bytes / 8
    };
    let tile = ELASTIC_TILE_CHARGE_BYTES;
    let capped = raw.min(ELASTIC_SLAB_HARD_MAX_CAP_BYTES);
    (capped / tile) * tile
}

/// Compute the initial conservative soft cap before reuse-driven growth.
pub fn compute_elastic_initial_cap_bytes(budget_bytes: u64, max_cap_bytes: u64) -> u64 {
    if max_cap_bytes == 0 {
        return 0;
    }
    let pilot = (budget_bytes / 64)
        .max(ELASTIC_INITIAL_CAP_FLOOR_BYTES)
        .min(max_cap_bytes);
    let tile = ELASTIC_TILE_CHARGE_BYTES;
    ((pilot / tile).max(1) * tile).min(max_cap_bytes)
}

/// Live telemetry snapshot of the unified elastic slab pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElasticSlabPoolStats {
    pub enabled: bool,
    pub frozen: bool,
    pub max_cap_bytes: u64,
    pub current_cap_bytes: u64,
    pub live_tiles: u64,
    pub free_tiles: u64,
    pub retired_tiles: u64,
    pub pinned_tiles: u64,
    pub aux_charged_bytes: u64,
    pub total_charged_bytes: u64,
    pub fresh_allocations: u64,
    pub tile_reuses: u64,
    pub cross_boundary_wipes: u64,
    pub tiles_reclaimed: u64,
    pub admissions_denied: u64,
    pub pagegive_bytes_returned: u64,
    pub file_refault_sheds: u64,
}

/// RAII reservation for auxiliary disposable metadata, directory, bitmap, or
/// replacement scratch bytes charged in [`MemoryAccounting`].
///
/// Charged strictly before allocation and released exactly once on drop.
#[derive(Debug)]
pub struct ElasticBytesGuard {
    pool: Arc<ElasticSlabPool>,
    bytes: u64,
}

impl ElasticBytesGuard {
    #[inline]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Shrink an auxiliary reservation after releasing scratch bytes.
    pub fn shrink_to(&mut self, new_bytes: u64) {
        assert!(
            new_bytes <= self.bytes,
            "elastic auxiliary reservation cannot grow via shrink_to"
        );
        let delta = self.bytes - new_bytes;
        if delta > 0 {
            self.bytes = new_bytes;
            self.pool.release_aux_bytes(delta);
        }
    }
}

impl Drop for ElasticBytesGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let delta = self.bytes;
            self.bytes = 0;
            self.pool.release_aux_bytes(delta);
        }
    }
}

struct FreeSlab {
    bytes: Vec<u8>,
    last_boundary: ElasticBoundaryTag,
}

#[derive(Debug)]
struct ElasticTileInner {
    bytes: Vec<u8>,
    boundary: ElasticBoundaryTag,
    accounting: Weak<MemoryAccounting>,
    charged: AtomicBool,
}

impl ElasticTileInner {
    fn release_charge_once(&self) {
        if self.charged.swap(false, Ordering::AcqRel) {
            if let Some(accounting) = self.accounting.upgrade() {
                accounting.release_elastic_accel(ELASTIC_TILE_CHARGE_BYTES);
            }
        }
    }

    /// Exclusively own the payload buffer, return interior OS pages via
    /// PMD-safe `pagegive` on Linux, release its ledger credit once, and drop.
    fn dispose_exclusively(mut self) -> u64 {
        let advised = reddb_file::pagegive::advise_discardable_slice_pmd_safe(&mut self.bytes)
            .map(|report| report.bytes_advised as u64)
            .unwrap_or(0);
        self.release_charge_once();
        advised
    }
}

impl Drop for ElasticTileInner {
    fn drop(&mut self) {
        // Safety net if a pinned reader outlives pool teardown or a panic unwinds.
        self.release_charge_once();
    }
}

/// Immutable shared handle to a published `64 KiB` flat elastic tile.
///
/// Readers clone this handle (`Arc` bump) without blocking retirement or
/// reclamation. A tile is never mutated once wrapped in [`ElasticTile`].
#[derive(Debug, Clone)]
pub struct ElasticTile {
    inner: Arc<ElasticTileInner>,
}

impl ElasticTile {
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.inner.bytes
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.bytes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.bytes.is_empty()
    }

    #[inline]
    pub fn boundary(&self) -> ElasticBoundaryTag {
        self.inner.boundary
    }

    /// True when no concurrent reader holds another clone of this tile.
    #[inline]
    pub fn is_exclusively_owned(&self) -> bool {
        Arc::strong_count(&self.inner) == 1
    }

    /// Take exclusive mutable ownership of a detached tile when no concurrent
    /// reader pins it. Returns `Err(self)` unchanged if another reader still
    /// holds a clone.
    pub fn try_into_mut(self) -> Result<ElasticTileMut, Self> {
        match Arc::try_unwrap(self.inner) {
            Ok(inner) => Ok(ElasticTileMut { inner }),
            Err(inner) => Err(Self { inner }),
        }
    }
}

/// Exclusively owned, mutable `64 KiB` flat tile before publication.
///
/// Call [`Self::freeze`] to publish as an immutable [`ElasticTile`], or drop
/// to release its buffer and exact ledger credit cleanly.
#[derive(Debug)]
pub struct ElasticTileMut {
    inner: ElasticTileInner,
}

impl ElasticTileMut {
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.inner.bytes
    }

    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.inner.bytes
    }

    #[inline]
    pub fn boundary(&self) -> ElasticBoundaryTag {
        self.inner.boundary
    }

    /// Publish this tile as an immutable shared [`ElasticTile`].
    #[inline]
    pub fn freeze(self) -> ElasticTile {
        ElasticTile {
            inner: Arc::new(self.inner),
        }
    }
}

struct PoolState {
    max_cap_bytes: u64,
    current_cap_bytes: u64,
    effective_cap_bytes: u64,
    frozen: bool,
    clean_samples: u32,
    reuses_at_last_growth: u64,
    live_tiles: usize,
    aux_charged_bytes: u64,
    free: Vec<FreeSlab>,
    retired: VecDeque<Arc<ElasticTileInner>>,
    fresh_allocations: u64,
    tile_reuses: u64,
    cross_boundary_wipes: u64,
    tiles_reclaimed: u64,
    admissions_denied: u64,
    pagegive_bytes_returned: u64,
    file_refault_sheds: u64,
}

impl PoolState {
    #[inline]
    fn live_tile_bytes(&self) -> u64 {
        (self.live_tiles as u64).saturating_mul(ELASTIC_TILE_CHARGE_BYTES)
    }

    #[inline]
    fn total_charged_bytes(&self) -> u64 {
        self.live_tile_bytes()
            .saturating_add(self.aux_charged_bytes)
    }

    #[inline]
    fn active_cap_bytes(&self) -> u64 {
        if self.frozen {
            0
        } else {
            self.effective_cap_bytes.min(self.max_cap_bytes)
        }
    }
}

/// Shared disposable `64 KiB` tile allocator integrated with [`MemoryAccounting`].
pub struct ElasticSlabPool {
    accounting: Weak<MemoryAccounting>,
    budget_bytes: u64,
    state: Mutex<PoolState>,
    /// Fast lock-free mirror of `(enabled && !frozen && effective_cap_bytes > 0)`
    /// so cold/disabled profiles bypass with a single relaxed atomic load.
    accepting_admissions: AtomicBool,
    /// Fast lock-free mirror of total tile + aux bytes currently owned.
    charged_bytes_fast: AtomicU64,
}

impl std::fmt::Debug for ElasticSlabPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let stats = self.stats();
        f.debug_struct("ElasticSlabPool")
            .field("stats", &stats)
            .finish()
    }
}

impl ElasticSlabPool {
    /// Construct a pool bound to `accounting` via a non-owning [`Weak`] link
    /// (preventing any `Arc` cycle when stored inside [`MemoryAccounting`]).
    pub fn new(accounting: &Arc<MemoryAccounting>) -> Self {
        let budget_bytes = accounting.budget().resolved_bytes;
        let max_cap_bytes =
            compute_elastic_max_cap_bytes(budget_bytes, accounting.elastic_borrowing_enabled());
        let initial_cap = compute_elastic_initial_cap_bytes(budget_bytes, max_cap_bytes);
        let enabled = max_cap_bytes > 0;
        Self {
            accounting: Arc::downgrade(accounting),
            budget_bytes,
            state: Mutex::new(PoolState {
                max_cap_bytes,
                current_cap_bytes: initial_cap,
                effective_cap_bytes: initial_cap,
                frozen: !enabled,
                clean_samples: 0,
                reuses_at_last_growth: 0,
                live_tiles: 0,
                aux_charged_bytes: 0,
                free: Vec::new(),
                retired: VecDeque::with_capacity(64),
                fresh_allocations: 0,
                tile_reuses: 0,
                cross_boundary_wipes: 0,
                tiles_reclaimed: 0,
                admissions_denied: 0,
                pagegive_bytes_returned: 0,
                file_refault_sheds: 0,
            }),
            accepting_admissions: AtomicBool::new(enabled),
            charged_bytes_fast: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.state.lock().max_cap_bytes > 0
    }

    #[inline]
    pub fn is_accepting_admissions(&self) -> bool {
        self.accepting_admissions.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn charged_bytes(&self) -> u64 {
        self.charged_bytes_fast.load(Ordering::Relaxed)
    }

    /// Snapshot live pool counters and tile residency.
    pub fn stats(&self) -> ElasticSlabPoolStats {
        let state = self.state.lock();
        let pinned_tiles = state
            .retired
            .iter()
            .filter(|tile| Arc::strong_count(tile) > 1)
            .count() as u64;
        ElasticSlabPoolStats {
            enabled: state.max_cap_bytes > 0,
            frozen: state.frozen,
            max_cap_bytes: state.max_cap_bytes,
            current_cap_bytes: state.effective_cap_bytes,
            live_tiles: state.live_tiles as u64,
            free_tiles: state.free.len() as u64,
            retired_tiles: state.retired.len() as u64,
            pinned_tiles,
            aux_charged_bytes: state.aux_charged_bytes,
            total_charged_bytes: state.total_charged_bytes(),
            fresh_allocations: state.fresh_allocations,
            tile_reuses: state.tile_reuses,
            cross_boundary_wipes: state.cross_boundary_wipes,
            tiles_reclaimed: state.tiles_reclaimed,
            admissions_denied: state.admissions_denied,
            pagegive_bytes_returned: state.pagegive_bytes_returned,
            file_refault_sheds: state.file_refault_sheds,
        }
    }

    /// Reserve auxiliary disposable bytes (directories, dirty bitmaps, string
    /// dictionaries, or scratch) strictly BEFORE allocating them.
    pub fn try_reserve_aux_bytes(self: &Arc<Self>, bytes: u64) -> Option<ElasticBytesGuard> {
        if bytes == 0 {
            return Some(ElasticBytesGuard {
                pool: Arc::clone(self),
                bytes: 0,
            });
        }
        if !self.accepting_admissions.load(Ordering::Relaxed) {
            self.state.lock().admissions_denied += 1;
            return None;
        }
        let accounting = self.accounting.upgrade()?;
        if accounting.elastic_borrowing_paused() {
            self.state.lock().admissions_denied += 1;
            return None;
        }
        let mut state = self.state.lock();
        let cap = state.active_cap_bytes();
        let Some(projected) = state.total_charged_bytes().checked_add(bytes) else {
            state.admissions_denied += 1;
            return None;
        };
        if projected > cap {
            state.admissions_denied += 1;
            return None;
        }
        if !accounting.try_reserve_elastic_accel(bytes, cap) {
            state.admissions_denied += 1;
            return None;
        }
        state.aux_charged_bytes += bytes;
        self.charged_bytes_fast
            .store(state.total_charged_bytes(), Ordering::Relaxed);
        Some(ElasticBytesGuard {
            pool: Arc::clone(self),
            bytes,
        })
    }

    fn release_aux_bytes(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut state = self.state.lock();
        state.aux_charged_bytes = state
            .aux_charged_bytes
            .checked_sub(bytes)
            .expect("elastic aux bytes released once");
        self.charged_bytes_fast
            .store(state.total_charged_bytes(), Ordering::Relaxed);
        drop(state);
        if let Some(accounting) = self.accounting.upgrade() {
            accounting.release_elastic_accel(bytes);
        }
    }

    /// Acquire one exclusively owned mutable `64 KiB` tile for `boundary`.
    ///
    /// - Reuses an already-charged free-list slab when available (wiping it
    ///   completely if `boundary` differs from its previous tenant/model).
    /// - Otherwise probes a bounded slice of retired tiles for unpinned reuse.
    /// - Otherwise charges [`ELASTIC_TILE_CHARGE_BYTES`] in [`MemoryAccounting`]
    ///   *before* allocating a fresh `64 KiB` vector (rolling back credit on
    ///   fallible allocation failure).
    pub fn try_acquire_tile(&self, boundary: ElasticBoundaryTag) -> Option<ElasticTileMut> {
        if !self.accepting_admissions.load(Ordering::Relaxed) {
            self.state.lock().admissions_denied += 1;
            return None;
        }
        let accounting = self.accounting.upgrade()?;
        if accounting.elastic_borrowing_paused() {
            self.state.lock().admissions_denied += 1;
            return None;
        }

        // Fast path: reuse from free list (or reclaim a few retired unpinned slabs).
        let (reused, wipe_needed, cap_for_fresh, drained_free, drained_retired) = {
            let mut state = self.state.lock();
            let cap = state.active_cap_bytes();
            if cap == 0 {
                state.admissions_denied += 1;
                return None;
            }
            let (drained_free, drained_retired) =
                if state.free.is_empty() && !state.retired.is_empty() {
                    Self::collect_locked(&mut state, 8, &self.charged_bytes_fast)
                } else {
                    (Vec::new(), Vec::new())
                };
            if state.total_charged_bytes() <= cap {
                if let Some(slab) = state.free.pop() {
                    let wipe = slab.last_boundary != boundary;
                    state.tile_reuses += 1;
                    if wipe {
                        state.cross_boundary_wipes += 1;
                    }
                    (Some(slab.bytes), wipe, 0, drained_free, drained_retired)
                } else {
                    let Some(projected) = state
                        .total_charged_bytes()
                        .checked_add(ELASTIC_TILE_CHARGE_BYTES)
                    else {
                        state.admissions_denied += 1;
                        drop(state);
                        self.dispose_slabs_unlocked(drained_free, drained_retired);
                        return None;
                    };
                    if projected > cap {
                        state.admissions_denied += 1;
                        drop(state);
                        self.dispose_slabs_unlocked(drained_free, drained_retired);
                        return None;
                    }
                    (None, false, cap, drained_free, drained_retired)
                }
            } else {
                state.admissions_denied += 1;
                drop(state);
                self.dispose_slabs_unlocked(drained_free, drained_retired);
                return None;
            }
        };
        if !drained_free.is_empty() || !drained_retired.is_empty() {
            self.dispose_slabs_unlocked(drained_free, drained_retired);
        }

        if let Some(mut bytes) = reused {
            if wipe_needed {
                bytes.fill(0);
            }
            debug_assert_eq!(bytes.len(), ELASTIC_TILE_BYTES);
            return Some(ElasticTileMut {
                inner: ElasticTileInner {
                    bytes,
                    boundary,
                    accounting: Weak::clone(&self.accounting),
                    charged: AtomicBool::new(true),
                },
            });
        }

        // Charge authoritative admission ledger BEFORE allocating the 64 KiB heap buffer.
        if !accounting.try_reserve_elastic_accel(ELASTIC_TILE_CHARGE_BYTES, cap_for_fresh) {
            self.state.lock().admissions_denied += 1;
            return None;
        }

        let mut bytes = Vec::new();
        if bytes.try_reserve_exact(ELASTIC_TILE_BYTES).is_err() {
            accounting.release_elastic_accel(ELASTIC_TILE_CHARGE_BYTES);
            self.state.lock().admissions_denied += 1;
            return None;
        }
        bytes.resize(ELASTIC_TILE_BYTES, 0);

        let mut state = self.state.lock();
        state.live_tiles += 1;
        state.fresh_allocations += 1;
        self.charged_bytes_fast
            .store(state.total_charged_bytes(), Ordering::Relaxed);
        drop(state);

        Some(ElasticTileMut {
            inner: ElasticTileInner {
                bytes,
                boundary,
                accounting: Weak::clone(&self.accounting),
                charged: AtomicBool::new(true),
            },
        })
    }

    /// Acquire `count` zeroed mutable tiles atomically; if any tile cannot be
    /// admitted, already-acquired tiles are returned to the pool immediately.
    pub fn try_acquire_tiles(
        &self,
        count: usize,
        boundary: ElasticBoundaryTag,
    ) -> Option<Vec<ElasticTileMut>> {
        if count == 0 {
            return Some(Vec::new());
        }
        let mut tiles = Vec::with_capacity(count);
        for _ in 0..count {
            match self.try_acquire_tile(boundary) {
                Some(tile) => tiles.push(tile),
                None => {
                    for acquired in tiles {
                        self.retire_mut(acquired);
                    }
                    return None;
                }
            }
        }
        Some(tiles)
    }

    /// Return an unused exclusively-owned mutable tile to the pool (reusable
    /// if under cap & unfrozen, otherwise freed with exact credit release).
    pub fn retire_mut(&self, tile: ElasticTileMut) {
        self.retire_tile(tile.freeze());
    }

    /// Retire one published [`ElasticTile`].
    ///
    /// - If no concurrent reader pins it and the pool is unfrozen & within
    ///   cap, its `64 KiB` buffer returns directly to the free list in O(1).
    /// - If no concurrent reader pins it and the pool is frozen or over cap,
    ///   its OS pages are returned via `pagegive` and its ledger credit is
    ///   released immediately.
    /// - If a concurrent reader still pins it, the `Arc` moves into the
    ///   bounded `retired` queue and remains charged until collected after
    ///   the last reader drops.
    pub fn retire_tile(&self, tile: ElasticTile) {
        self.retire_tiles(std::iter::once(tile));
    }

    /// Retire a batch of published tiles in one lock acquisition.
    pub fn retire_tiles(&self, tiles: impl IntoIterator<Item = ElasticTile>) {
        let mut to_dispose: Vec<ElasticTileInner> = Vec::new();
        {
            let mut state = self.state.lock();
            let cap = state.active_cap_bytes();
            for tile in tiles {
                match Arc::try_unwrap(tile.inner) {
                    Ok(mut inner) => {
                        if !state.frozen && state.total_charged_bytes() <= cap {
                            let boundary = inner.boundary;
                            let bytes = std::mem::take(&mut inner.bytes);
                            // Keep charge alive in the pool's free list so
                            // dropping `inner` shell does NOT double-release.
                            inner.charged.store(false, Ordering::Release);
                            state.free.push(FreeSlab {
                                bytes,
                                last_boundary: boundary,
                            });
                        } else if to_dispose.len() < FOREGROUND_INLINE_DISPOSE_MAX_TILES {
                            state.live_tiles = state
                                .live_tiles
                                .checked_sub(1)
                                .expect("elastic live_tiles underflow");
                            state.tiles_reclaimed += 1;
                            to_dispose.push(inner);
                        } else {
                            // Never perform bulk `madvise` + deallocation synchronously on
                            // a foreground request thread: defer excess tiles onto
                            // `retired` in O(1) for incremental background collection.
                            state.retired.push_back(Arc::new(inner));
                        }
                    }
                    Err(pinned) => {
                        state.retired.push_back(pinned);
                    }
                }
            }
            self.charged_bytes_fast
                .store(state.total_charged_bytes(), Ordering::Relaxed);
        }
        let mut advised_total = 0u64;
        for inner in to_dispose {
            advised_total = advised_total.saturating_add(inner.dispose_exclusively());
        }
        if advised_total > 0 {
            self.state.lock().pagegive_bytes_returned += advised_total;
        }
    }

    /// Probe up to `max_probes` retired/free tiles, recycling unpinned tiles
    /// when within cap or reclaiming them back to the OS & ledger when frozen
    /// or over cap. Returns total ledger bytes freed.
    pub fn collect_bounded(&self, max_probes: usize) -> u64 {
        let (freed_free, retired_to_dispose) = {
            let mut state = self.state.lock();
            Self::collect_locked(&mut state, max_probes, &self.charged_bytes_fast)
        };
        self.dispose_slabs_unlocked(freed_free, retired_to_dispose)
    }

    fn dispose_slabs_unlocked(
        &self,
        freed_free: Vec<Vec<u8>>,
        retired_to_dispose: Vec<ElasticTileInner>,
    ) -> u64 {
        let free_count = freed_free.len();
        let retired_count = retired_to_dispose.len();
        if free_count == 0 && retired_count == 0 {
            return 0;
        }
        let mut advised_total = 0u64;
        for mut bytes in freed_free {
            advised_total = advised_total.saturating_add(
                reddb_file::pagegive::advise_discardable_slice_pmd_safe(&mut bytes)
                    .map(|r| r.bytes_advised as u64)
                    .unwrap_or(0),
            );
            drop(bytes);
        }
        if free_count > 0 {
            let free_bytes = (free_count as u64).saturating_mul(ELASTIC_TILE_CHARGE_BYTES);
            if let Some(accounting) = self.accounting.upgrade() {
                accounting.release_elastic_accel(free_bytes);
            }
        }
        for inner in retired_to_dispose {
            advised_total = advised_total.saturating_add(inner.dispose_exclusively());
        }
        if advised_total > 0 {
            let mut state = self.state.lock();
            state.pagegive_bytes_returned =
                state.pagegive_bytes_returned.saturating_add(advised_total);
        }
        ((free_count + retired_count) as u64).saturating_mul(ELASTIC_TILE_CHARGE_BYTES)
    }

    fn collect_locked(
        state: &mut PoolState,
        mut probes: usize,
        charged_bytes_fast: &AtomicU64,
    ) -> (Vec<Vec<u8>>, Vec<ElasticTileInner>) {
        let mut freed_free = Vec::new();
        let mut retired_to_dispose = Vec::new();
        let cap = state.active_cap_bytes();

        while probes > 0 {
            if (state.frozen || state.total_charged_bytes() > cap) && !state.free.is_empty() {
                if let Some(slab) = state.free.pop() {
                    state.live_tiles = state
                        .live_tiles
                        .checked_sub(1)
                        .expect("elastic live_tiles underflow");
                    state.tiles_reclaimed += 1;
                    freed_free.push(slab.bytes);
                    probes -= 1;
                    continue;
                }
            }

            let pending = state.retired.len();
            if pending == 0 {
                break;
            }
            let scan = pending.min(probes);
            for _ in 0..scan {
                let Some(pin) = state.retired.pop_front() else {
                    break;
                };
                match Arc::try_unwrap(pin) {
                    Ok(mut inner) => {
                        if state.frozen || state.total_charged_bytes() > cap {
                            state.live_tiles = state
                                .live_tiles
                                .checked_sub(1)
                                .expect("elastic live_tiles underflow");
                            state.tiles_reclaimed += 1;
                            retired_to_dispose.push(inner);
                        } else {
                            let boundary = inner.boundary;
                            let bytes = std::mem::take(&mut inner.bytes);
                            inner.charged.store(false, Ordering::Release);
                            state.free.push(FreeSlab {
                                bytes,
                                last_boundary: boundary,
                            });
                        }
                    }
                    Err(still_pinned) => {
                        state.retired.push_back(still_pinned);
                    }
                }
            }
            break;
        }

        charged_bytes_fast.store(state.total_charged_bytes(), Ordering::Relaxed);
        (freed_free, retired_to_dispose)
    }

    /// Apply a live pressure/headroom update from `AllocatorPressure` and
    /// `HardwareGovernor`.
    ///
    /// - Under any pressure (`quarters < 4`), `governor_trim`, or paused
    ///   borrowing: freezes new admissions immediately, steps down the cap
    ///   (`3 -> 50%`, `2 -> 25%`, `<= 1 || governor_trim -> 0`), and drains
    ///   free & unpinned retired tiles.
    /// - Under clean pressure (`quarters == 4`, `!governor_trim`, `!paused`):
    ///   unfreezes admissions, and after [`CLEAN_SAMPLES_FOR_GROWTH`] clean
    ///   samples with observed reuse grows `current_cap_bytes` smoothly toward
    ///   `min(max_cap_bytes, external_headroom_cap)`.
    ///
    /// Returns total ledger bytes freed by draining free/unpinned slabs.
    pub fn apply_pressure(
        &self,
        quarters: u64,
        external_usage: Option<(u64, u64)>,
        governor_trim: bool,
        borrowing_paused: bool,
    ) -> u64 {
        let mut freed_free = Vec::new();
        let mut retired_to_dispose = Vec::new();

        {
            let mut state = self.state.lock();
            if state.max_cap_bytes == 0 {
                state.frozen = true;
                self.accepting_admissions.store(false, Ordering::Relaxed);
                return 0;
            }

            let external_cap = external_usage.map_or(state.max_cap_bytes, |(used, limit)| {
                if limit == 0 {
                    return 0;
                }
                // Keep at least 20% headroom on cgroup/host memory before lending
                // additional elastic capacity.
                let reserve = limit / 5;
                let headroom = limit.saturating_sub(used.saturating_add(reserve));
                (headroom / 2).min(state.max_cap_bytes)
            });

            if governor_trim || borrowing_paused || quarters < 4 {
                state.frozen = true;
                state.clean_samples = 0;
                let target = if governor_trim || borrowing_paused || quarters <= 1 {
                    0
                } else if quarters == 2 {
                    state.current_cap_bytes / 4
                } else {
                    state.current_cap_bytes / 2
                };
                let tile = ELASTIC_TILE_CHARGE_BYTES;
                state.effective_cap_bytes = ((target.min(external_cap)) / tile) * tile;
                self.accepting_admissions.store(false, Ordering::Relaxed);

                while (state.frozen || state.total_charged_bytes() > state.effective_cap_bytes)
                    && !state.free.is_empty()
                {
                    if let Some(slab) = state.free.pop() {
                        state.live_tiles = state
                            .live_tiles
                            .checked_sub(1)
                            .expect("elastic live_tiles underflow");
                        state.tiles_reclaimed += 1;
                        freed_free.push(slab.bytes);
                    }
                }
                let retired_probes = state.retired.len().min(DEFAULT_COLLECT_PROBES * 4);
                if retired_probes > 0 {
                    let (more_free, more_retired) =
                        Self::collect_locked(&mut state, retired_probes, &self.charged_bytes_fast);
                    freed_free.extend(more_free);
                    retired_to_dispose.extend(more_retired);
                } else {
                    self.charged_bytes_fast
                        .store(state.total_charged_bytes(), Ordering::Relaxed);
                }
            } else {
                // Clean sample: restore admissions and smoothly expand soft cap on reuse.
                state.frozen = false;
                state.clean_samples = state.clean_samples.saturating_add(1);
                if state.clean_samples >= CLEAN_SAMPLES_FOR_GROWTH
                    && state.tile_reuses > state.reuses_at_last_growth
                    && state.current_cap_bytes < state.max_cap_bytes
                {
                    let step = (state.current_cap_bytes / 4)
                        .max(ELASTIC_INITIAL_CAP_FLOOR_BYTES)
                        .max(self.budget_bytes / 64);
                    let tile = ELASTIC_TILE_CHARGE_BYTES;
                    let grown = state
                        .current_cap_bytes
                        .saturating_add(step)
                        .min(state.max_cap_bytes);
                    state.current_cap_bytes = (grown / tile) * tile;
                    state.reuses_at_last_growth = state.tile_reuses;
                    state.clean_samples = 0;
                }
                let tile = ELASTIC_TILE_CHARGE_BYTES;
                state.effective_cap_bytes =
                    (state.current_cap_bytes.min(external_cap) / tile) * tile;
                self.accepting_admissions
                    .store(state.effective_cap_bytes > 0, Ordering::Relaxed);
                // Incrementally drain any retired tiles left over from deferred
                // foreground retirement without blocking request threads.
                if !state.retired.is_empty() {
                    let retired_probes = state.retired.len().min(DEFAULT_COLLECT_PROBES);
                    let (more_free, more_retired) =
                        Self::collect_locked(&mut state, retired_probes, &self.charged_bytes_fast);
                    freed_free.extend(more_free);
                    retired_to_dispose.extend(more_retired);
                }
            }
        }

        self.dispose_slabs_unlocked(freed_free, retired_to_dispose)
    }

    /// Freeze admissions and drain all unpinned slabs immediately (used during
    /// emergency pressure or tests). Returns bytes reclaimed.
    pub fn drain_all_unpinned(&self) -> u64 {
        self.apply_pressure(1, None, true, true)
    }

    /// Give back idle free-list `64 KiB` slabs (and any unpinned retired slabs)
    /// when OS cgroup `workingset_refault_file` rises even below the nominal
    /// RAM pressure threshold.
    ///
    /// Preserves live active projections while returning idle buffers to the OS
    /// page cache via PMD-safe `pagegive` and pausing soft-cap growth until
    /// file-cache refaults stop. Returns ledger bytes freed.
    pub fn shed_free_slabs_on_file_refault(&self) -> u64 {
        let mut freed_free = Vec::new();
        let mut retired_to_dispose = Vec::new();
        {
            let mut state = self.state.lock();
            if state.max_cap_bytes == 0 {
                return 0;
            }
            state.clean_samples = 0;
            state.file_refault_sheds = state.file_refault_sheds.saturating_add(1);
            while let Some(slab) = state.free.pop() {
                state.live_tiles = state
                    .live_tiles
                    .checked_sub(1)
                    .expect("elastic live_tiles underflow");
                state.tiles_reclaimed += 1;
                freed_free.push(slab.bytes);
            }
            let scan = state.retired.len().min(DEFAULT_COLLECT_PROBES * 2);
            for _ in 0..scan {
                let Some(pin) = state.retired.pop_front() else {
                    break;
                };
                match Arc::try_unwrap(pin) {
                    Ok(inner) => {
                        state.live_tiles = state
                            .live_tiles
                            .checked_sub(1)
                            .expect("elastic live_tiles underflow");
                        state.tiles_reclaimed += 1;
                        retired_to_dispose.push(inner);
                    }
                    Err(still_pinned) => {
                        state.retired.push_back(still_pinned);
                    }
                }
            }
            self.charged_bytes_fast
                .store(state.total_charged_bytes(), Ordering::Relaxed);
        }
        self.dispose_slabs_unlocked(freed_free, retired_to_dispose)
    }
}

impl Drop for ElasticSlabPool {
    fn drop(&mut self) {
        let mut state = self.state.lock();
        let free_count = state.free.len();
        for mut slab in state.free.drain(..) {
            let _ = reddb_file::pagegive::advise_discardable_slice_pmd_safe(&mut slab.bytes);
        }
        state.live_tiles = state.live_tiles.saturating_sub(free_count);
        state.retired.clear();
        let free_bytes = (free_count as u64).saturating_mul(ELASTIC_TILE_CHARGE_BYTES);
        if free_bytes > 0 {
            if let Some(accounting) = self.accounting.upgrade() {
                accounting.release_elastic_accel(free_bytes);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory_budget::{MemoryBudget, MemoryBudgetSource};
    use crate::storage::profile::DeployProfile;

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    fn make_accounting(bytes: u64, profile: DeployProfile) -> Arc<MemoryAccounting> {
        Arc::new(MemoryAccounting::new(
            MemoryBudget {
                resolved_bytes: bytes,
                source: MemoryBudgetSource::Config,
            },
            profile,
        ))
    }

    #[test]
    fn edge_and_serverless_profiles_strictly_bypass_elastic_slab_pool() {
        for (bytes, profile) in [
            (128 * MIB, DeployProfile::Embedded),
            (256 * MIB, DeployProfile::Embedded),
            (256 * MIB, DeployProfile::Cluster),
            (256 * MIB, DeployProfile::Serverless),
            (4 * GIB, DeployProfile::Serverless),
        ] {
            let acc = make_accounting(bytes, profile);
            let pool = acc.elastic_slab_pool();
            let stats = pool.stats();
            assert!(
                !stats.enabled,
                "{profile:?} @ {bytes} must disable elastic pool"
            );
            assert_eq!(stats.max_cap_bytes, 0);
            assert!(pool
                .try_acquire_tile(ElasticBoundaryTag::new(ElasticModelKind::Sql, 1))
                .is_none());
            assert!(pool.try_reserve_aux_bytes(4096).is_none());
            assert_eq!(acc.elastic_accel_bytes(), 0);
        }
    }

    #[test]
    fn ram_scaling_curve_admits_reuses_and_drains_cleanly_across_pinned_readers() {
        let sql_tenant_a = ElasticBoundaryTag::new(ElasticModelKind::Sql, 0xAA);
        let doc_tenant_b = ElasticBoundaryTag::new(ElasticModelKind::Document, 0xBB);

        // Verify monotonic max-cap scaling across RAM sweep: 1 GiB -> 2 GiB -> 4 GiB -> 8 GiB -> 32 GiB.
        let caps: Vec<u64> = [GIB, 2 * GIB, 4 * GIB, 8 * GIB, 32 * GIB]
            .into_iter()
            .map(|b| compute_elastic_max_cap_bytes(b, true))
            .collect();
        for pair in caps.windows(2) {
            assert!(pair[1] > pair[0], "caps must grow monotonically: {caps:?}");
        }

        let acc = make_accounting(4 * GIB, DeployProfile::Cluster);
        let pool = acc.elastic_slab_pool();
        let initial_cap_tiles =
            (pool.stats().current_cap_bytes / ELASTIC_TILE_CHARGE_BYTES) as usize;
        assert!(initial_cap_tiles >= 256);

        let batch = 64usize;
        let mut active = Vec::with_capacity(batch);
        for _ in 0..batch {
            let mut tile = pool.try_acquire_tile(sql_tenant_a).expect("initial tile");
            tile.as_mut_slice().fill(0x5A);
            active.push(tile.freeze());
        }
        assert_eq!(pool.stats().fresh_allocations, batch as u64);
        assert_eq!(
            acc.elastic_accel_bytes(),
            (batch as u64) * ELASTIC_TILE_CHARGE_BYTES
        );

        // 12 retire/reuse cycles across security boundary: zero fresh allocations after warmup,
        // and cross-boundary slabs are zero-wiped before reuse.
        for cycle in 0..12u64 {
            pool.retire_tiles(active.drain(..));
            let boundary = if cycle % 2 == 0 {
                doc_tenant_b
            } else {
                sql_tenant_a
            };
            for _ in 0..batch {
                let mut tile = pool.try_acquire_tile(boundary).expect("reused tile");
                assert!(
                    tile.as_slice().iter().all(|&b| b == 0),
                    "cross-boundary slab must be zero-wiped before reuse"
                );
                tile.as_mut_slice().fill((cycle as u8).wrapping_add(1));
                active.push(tile.freeze());
            }
        }
        let after_cycles = pool.stats();
        assert_eq!(after_cycles.fresh_allocations, batch as u64);
        assert_eq!(after_cycles.tile_reuses, (batch * 12) as u64);
        assert_eq!(after_cycles.cross_boundary_wipes, (batch * 12) as u64);

        // Pin 4 tiles as active readers, then trigger pressure freeze & drain.
        let pins: Vec<ElasticTile> = active.iter().step_by(16).cloned().collect();
        assert_eq!(pins.len(), 4);
        pool.retire_tiles(active.drain(..));
        let freed = pool.apply_pressure(1, Some((95, 100)), true, false);
        assert!(freed >= ((batch - pins.len()) as u64) * ELASTIC_TILE_CHARGE_BYTES);
        assert!(pool.try_acquire_tile(sql_tenant_a).is_none());
        let while_pinned = pool.stats();
        assert_eq!(while_pinned.live_tiles, pins.len() as u64);
        assert_eq!(while_pinned.pinned_tiles, pins.len() as u64);
        assert_eq!(
            acc.elastic_accel_bytes(),
            (pins.len() as u64) * ELASTIC_TILE_CHARGE_BYTES
        );
        for pin in &pins {
            assert_eq!(pin.as_slice()[ELASTIC_TILE_BYTES - 1], 12);
        }

        // Dropping final reader pins + bounded collection returns ledger to exact 0 B.
        drop(pins);
        let final_freed = pool.collect_bounded(64);
        assert_eq!(final_freed, 4u64 * ELASTIC_TILE_CHARGE_BYTES);
        assert_eq!(pool.stats().live_tiles, 0);
        assert_eq!(acc.elastic_accel_bytes(), 0);
    }

    #[test]
    fn clean_pressure_samples_with_reuse_grow_soft_cap_up_to_external_headroom() {
        let acc = make_accounting(4 * GIB, DeployProfile::Cluster);
        let pool = acc.elastic_slab_pool();
        let start_cap = pool.stats().current_cap_bytes;
        assert!(start_cap < pool.stats().max_cap_bytes);

        let tag = ElasticBoundaryTag::new(ElasticModelKind::Sql, 7);
        let t1 = pool.try_acquire_tile(tag).expect("tile 1").freeze();
        pool.retire_tile(t1);
        let t2 = pool.try_acquire_tile(tag).expect("reused tile").freeze();
        assert!(pool.stats().tile_reuses >= 1);

        // Two clean samples with ample cgroup headroom expand the soft cap smoothly.
        pool.apply_pressure(4, Some((512 * MIB, 4 * GIB)), false, false);
        assert_eq!(pool.stats().current_cap_bytes, start_cap);
        pool.apply_pressure(4, Some((512 * MIB, 4 * GIB)), false, false);
        assert!(pool.stats().current_cap_bytes > start_cap);

        pool.retire_tile(t2);
        pool.drain_all_unpinned();
        assert_eq!(acc.elastic_accel_bytes(), 0);
    }

    #[test]
    fn aux_guard_charges_before_use_shrinks_and_releases_exact_once() {
        let acc = make_accounting(2 * GIB, DeployProfile::Embedded);
        let pool = acc.elastic_slab_pool();
        let mut guard = pool.try_reserve_aux_bytes(128 * 1024).expect("aux reserve");
        assert_eq!(acc.elastic_accel_bytes(), 128 * 1024);
        assert_eq!(pool.stats().aux_charged_bytes, 128 * 1024);

        guard.shrink_to(32 * 1024);
        assert_eq!(acc.elastic_accel_bytes(), 32 * 1024);
        assert_eq!(pool.stats().aux_charged_bytes, 32 * 1024);

        drop(guard);
        assert_eq!(acc.elastic_accel_bytes(), 0);
        assert_eq!(pool.stats().aux_charged_bytes, 0);
    }

    #[test]
    fn file_refault_sheds_free_slabs_first_without_evicting_active_tiles() {
        let acc = make_accounting(4 * GIB, DeployProfile::Cluster);
        let pool = acc.elastic_slab_pool();
        let tag = ElasticBoundaryTag::new(ElasticModelKind::Sql, 99);

        let mut active = Vec::new();
        for i in 0..8u8 {
            let mut tile = pool.try_acquire_tile(tag).expect("tile");
            tile.as_mut_slice().fill(i + 1);
            active.push(tile.freeze());
        }
        // Move half the tiles to the free list while keeping 4 live active tiles.
        let idle: Vec<_> = active.drain(4..).collect();
        pool.retire_tiles(idle);
        assert_eq!(pool.stats().free_tiles, 4);
        assert_eq!(pool.stats().live_tiles, 8);

        let reclaimed = pool.shed_free_slabs_on_file_refault();
        assert_eq!(reclaimed, 4 * ELASTIC_TILE_CHARGE_BYTES);
        let after = pool.stats();
        assert_eq!(after.free_tiles, 0);
        assert_eq!(after.live_tiles, 4);
        assert_eq!(after.file_refault_sheds, 1);
        assert!(
            !after.frozen,
            "file refault give-back keeps live pool unfrozen"
        );
        assert_eq!(acc.elastic_accel_bytes(), 4 * ELASTIC_TILE_CHARGE_BYTES);
        for (i, tile) in active.iter().enumerate() {
            assert_eq!(tile.as_slice()[0], (i as u8) + 1);
        }

        pool.retire_tiles(active);
        pool.drain_all_unpinned();
        assert_eq!(acc.elastic_accel_bytes(), 0);
    }

    #[test]
    fn foreground_retire_caps_inline_disposal_and_defers_bulk_drop_off_request_path() {
        let acc = make_accounting(4 * GIB, DeployProfile::Cluster);
        let pool = acc.elastic_slab_pool();
        let tag = ElasticBoundaryTag::new(ElasticModelKind::Sql, 123);

        let mut active = Vec::with_capacity(24);
        for _ in 0..24 {
            active.push(pool.try_acquire_tile(tag).expect("tile").freeze());
        }
        assert_eq!(pool.stats().live_tiles, 24);

        // Freeze pool so retiring active tiles must dispose rather than recycle.
        pool.apply_pressure(1, Some((95, 100)), true, false);
        assert!(pool.stats().frozen);

        // Retiring 24 unpinned tiles on a foreground thread disposes at most
        // `FOREGROUND_INLINE_DISPOSE_MAX_TILES` (8) inline and defers the rest
        // onto `retired` in O(1).
        pool.retire_tiles(active);
        let mid = pool.stats();
        assert_eq!(
            mid.tiles_reclaimed,
            FOREGROUND_INLINE_DISPOSE_MAX_TILES as u64
        );
        assert_eq!(
            mid.retired_tiles,
            (24 - FOREGROUND_INLINE_DISPOSE_MAX_TILES) as u64
        );
        assert_eq!(
            mid.live_tiles,
            (24 - FOREGROUND_INLINE_DISPOSE_MAX_TILES) as u64
        );
        assert_eq!(
            acc.elastic_accel_bytes(),
            mid.live_tiles * ELASTIC_TILE_CHARGE_BYTES
        );

        // Background bounded collection drains remaining deferred tiles cleanly.
        let freed = pool.collect_bounded(DEFAULT_COLLECT_PROBES);
        assert_eq!(
            freed,
            ((24 - FOREGROUND_INLINE_DISPOSE_MAX_TILES) as u64) * ELASTIC_TILE_CHARGE_BYTES
        );
        assert_eq!(pool.stats().live_tiles, 0);
        assert_eq!(pool.stats().retired_tiles, 0);
        assert_eq!(acc.elastic_accel_bytes(), 0);
    }
}
