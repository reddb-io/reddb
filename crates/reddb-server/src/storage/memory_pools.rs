//! Budget shares and the one shared accounting pool — ADR 0073 §2 made
//! executable.
//!
//! The budget resolved at boot (`memory_budget`, ADR 0073 §1) is divided into
//! **named shares** by a single allocation policy. The big memory consumers
//! pre-size their structures from those shares and report live usage into
//! **one shared accounting pool**.
//!
//! Per-subsystem caps *without* shared accounting are explicitly rejected by
//! the ADR: each subsystem stays individually "within limits" while the sum
//! kills the process (OOM by summation). One pool, one total.
//!
//! The invariant that makes the pool meaningful is
//!
//! > **Σ(shares) ≤ budget**
//!
//! It holds by construction: every share is `(budget / 10_000) * basis_points`
//! and the policy's basis points sum to at most `10_000`. Boot asserts both
//! halves of that statement rather than trusting the arithmetic.
//!
//! Reporting uses one atomic per pool. Runtime admission also shares a short
//! ledger lock for sampled storage, outstanding mutations and owned query
//! buffers. The ledger never holds storage locks or samples storage itself;
//! callbacks can reserve output while the sampler waits for their read locks.

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Once, OnceLock};

/// Minimum resolved memory budget (`> 256 MiB`) required before enabling
/// per-thread query-buffer headroom leases (`B-105`). Tight `<= 256 MiB`
/// containers always run exact global CAS admission with zero idle lease.
const TLS_QUERY_BUFFER_MIN_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// Per-thread bounded query-buffer headroom lease chunk (`256 KiB`, `B-105`).
/// Covers steady-state index-probe scratch reservations (`64–256 KiB`) purely
/// in thread-local storage with zero cross-core atomic bus traffic.
const TLS_QUERY_BUFFER_LEASE_BYTES: u64 = 256 * 1024;

/// Number of 128-byte-padded stripes for `QueryBuffers` live usage (`64` on
/// 64-bit servers to eliminate MESI cache-line bouncing on concurrent point
/// reads; `1` on 32-bit embedded builds).
#[cfg(target_pointer_width = "64")]
const QUERY_BUFFER_STAT_STRIPES: usize = 64;
#[cfg(not(target_pointer_width = "64"))]
const QUERY_BUFFER_STAT_STRIPES: usize = 1;

static NEXT_QUERY_BUFFER_STAT_STRIPE: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn current_query_buffer_stat_stripe() -> usize {
    if QUERY_BUFFER_STAT_STRIPES == 1 {
        0
    } else {
        thread_local! {
            static STRIPE: usize = NEXT_QUERY_BUFFER_STAT_STRIPE
                .fetch_add(1, Ordering::Relaxed)
                & (QUERY_BUFFER_STAT_STRIPES - 1);
        }
        STRIPE.with(|&idx| idx)
    }
}

/// Query-buffer bytes counted by the threads of one stripe. A buffer can be
/// charged on one stripe and released on another. Both counters only grow, and
/// wrap, so that a reader can compare all releases with all charges.
#[repr(align(128))]
#[derive(Debug, Default)]
struct QueryBufferStripe {
    charged: AtomicU64,
    released: AtomicU64,
}

/// Per-thread batched accounting slack (`1 MiB`, `Wave 5F-A / M-12B`).
///
/// Under 32–128 thread stress, updating shared pool atomics on every small
/// allocation/release causes severe cross-core cache-line bouncing. Accumulating
/// signed deltas per thread up to `±THREAD_LEDGER_SLACK_BYTES` and flushing at
/// threshold or request/batch boundaries eliminates almost all shared atomic
/// traffic while keeping total drift strictly bounded.
pub const THREAD_LEDGER_SLACK_BYTES: u64 = 1024 * 1024;

/// Cache-line-isolated (`128 B`) atomic `u64` preventing false sharing across
/// both x86 adjacent-line prefetch pairs (128 B) and ARM64 Graviton / Apple
/// Silicon coherency granules.
#[repr(align(128))]
#[derive(Debug)]
struct PaddedAtomicU64(AtomicU64);

impl PaddedAtomicU64 {
    const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }

    #[inline]
    fn load(&self, order: Ordering) -> u64 {
        self.0.load(order)
    }

    #[inline]
    fn store(&self, value: u64, order: Ordering) {
        self.0.store(value, order);
    }

    #[inline]
    fn fetch_add(&self, value: u64, order: Ordering) -> u64 {
        self.0.fetch_add(value, order)
    }

    #[inline]
    fn fetch_sub(&self, value: u64, order: Ordering) -> u64 {
        self.0.fetch_sub(value, order)
    }

    #[inline]
    fn fetch_update<F>(&self, set_order: Ordering, fetch_order: Ordering, f: F) -> Result<u64, u64>
    where
        F: FnMut(u64) -> Option<u64>,
    {
        self.0.fetch_update(set_order, fetch_order, f)
    }

    #[inline]
    fn compare_exchange_weak(
        &self,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> Result<u64, u64> {
        self.0.compare_exchange_weak(current, new, success, failure)
    }
}

static NEXT_ACCOUNTING_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Default)]
struct ThreadPoolLedger {
    accounting_id: u64,
    deltas: [i64; MEMORY_POOL_COUNT],
}

impl ThreadPoolLedger {
    const fn new() -> Self {
        Self {
            accounting_id: 0,
            deltas: [0; MEMORY_POOL_COUNT],
        }
    }

    #[inline]
    fn slot_for(&mut self, accounting_id: u64) -> &mut [i64; MEMORY_POOL_COUNT] {
        if self.accounting_id != accounting_id {
            self.accounting_id = accounting_id;
            self.deltas = [0; MEMORY_POOL_COUNT];
        }
        &mut self.deltas
    }
}

/// Shared committed-bytes ledger owned by [`MemoryAccounting`] and referenced
/// by thread-local query-buffer headroom leases (`B-105`) so thread exit can
/// always return any remaining leased bytes safely even if `MemoryAccounting`
/// has already been dropped.
#[derive(Debug)]
struct QueryBufferLeaseLedger {
    accounting_id: u64,
    committed: PaddedAtomicU64,
    epoch: PaddedAtomicU64,
}

impl QueryBufferLeaseLedger {
    fn new(accounting_id: u64) -> Self {
        Self {
            accounting_id,
            committed: PaddedAtomicU64::new(0),
            epoch: PaddedAtomicU64::new(1),
        }
    }

    #[inline]
    fn return_query_buffer_bytes(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let prev_committed = self.committed.fetch_sub(bytes, Ordering::Release);
        debug_assert!(
            prev_committed >= bytes,
            "admission committed ledger underflow on query buffer release"
        );
        if prev_committed < bytes {
            // A wrapped ledger looks full and would refuse every later query.
            self.committed
                .fetch_add(bytes - prev_committed, Ordering::Release);
        }
    }
}

#[derive(Debug)]
struct SharedCommittedBytes(Arc<QueryBufferLeaseLedger>);

impl SharedCommittedBytes {
    fn new(accounting_id: u64) -> Self {
        Self(Arc::new(QueryBufferLeaseLedger::new(accounting_id)))
    }

    #[inline]
    fn load(&self, order: Ordering) -> u64 {
        self.0.committed.load(order)
    }

    #[inline]
    fn fetch_add(&self, value: u64, order: Ordering) -> u64 {
        self.0.committed.fetch_add(value, order)
    }

    #[inline]
    fn fetch_sub(&self, value: u64, order: Ordering) -> u64 {
        self.0.committed.fetch_sub(value, order)
    }

    #[inline]
    fn compare_exchange_weak(
        &self,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> Result<u64, u64> {
        self.0
            .committed
            .compare_exchange_weak(current, new, success, failure)
    }

    #[inline]
    fn epoch(&self) -> u64 {
        self.0.epoch.load(Ordering::Acquire)
    }

    #[inline]
    fn bump_epoch(&self) {
        self.0.epoch.fetch_add(1, Ordering::Release);
    }

    #[inline]
    fn close(&self) {
        self.0.epoch.store(u64::MAX, Ordering::Release);
    }
}

#[derive(Default)]
struct QueryBufferTlsLease {
    ledger: Option<Arc<QueryBufferLeaseLedger>>,
    epoch: u64,
    remaining: u64,
}

impl QueryBufferTlsLease {
    const fn new() -> Self {
        Self {
            ledger: None,
            epoch: 0,
            remaining: 0,
        }
    }

    fn drain(&mut self) {
        if let Some(ledger) = self.ledger.take() {
            let rem = std::mem::take(&mut self.remaining);
            ledger.return_query_buffer_bytes(rem);
        } else {
            self.remaining = 0;
        }
        self.epoch = 0;
    }

    fn drain_if_matching(&mut self, accounting_id: u64) {
        if self
            .ledger
            .as_ref()
            .is_some_and(|ledger| ledger.accounting_id == accounting_id)
        {
            self.drain();
        }
    }
}

impl Drop for QueryBufferTlsLease {
    fn drop(&mut self) {
        self.drain();
    }
}

thread_local! {
    static THREAD_LEDGER: RefCell<ThreadPoolLedger> = const { RefCell::new(ThreadPoolLedger::new()) };
    static QUERY_BUFFER_TLS_LEASE: RefCell<QueryBufferTlsLease> = const { RefCell::new(QueryBufferTlsLease::new()) };
}

/// RAII scope guard that flushes this thread's buffered [`MemoryAccounting`]
/// deltas back to the shared 128-byte-padded pool atomics on drop (e.g. at
/// request or batch completion).
pub struct ThreadLedgerGuard<'a> {
    accounting: &'a MemoryAccounting,
}

impl Drop for ThreadLedgerGuard<'_> {
    fn drop(&mut self) {
        self.accounting.flush_thread_ledger();
    }
}

use super::engine::page_cache::MIN_CACHE_CAPACITY;
use super::memory_budget::MemoryBudget;
use super::profile::DeployProfile;

/// Fixed page size the page-cache share is divided by to obtain a slot count.
/// Pages are fixed size → slots are fixed size → the arena is preallocated.
pub const PAGE_CACHE_PAGE_SIZE_BYTES: u64 = reddb_file::PAGED_PAGE_SIZE as u64;

/// Denominator of the policy fractions. Shares are expressed in basis points
/// (parts per ten thousand) so the whole policy is integer arithmetic — no
/// float rounding standing between the budget and the invariant.
pub const BASIS_POINTS_PER_WHOLE: u32 = 10_000;

/// The big memory consumers that receive a slice of the budget.
///
/// Only structures whose growth is `O(data)` or `O(traffic)` belong here.
/// L2's *disk* extent is not memory and stays out; its RAM-resident metadata
/// (B+ tree index, synopsis filters) is accounted under [`MemoryPool::BlobCacheL1`]
/// because it is the blob cache's RAM footprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryPool {
    /// Pager page cache — preallocated 16 KiB slots (ADR 0033 SIEVE cache).
    PageCache,
    /// Blob Cache RAM tier: L1 entries plus L2's RAM-resident metadata.
    BlobCacheL1,
    /// Unified segment arena — active/retained segments and in-flight consolidation.
    SegmentArena,
    /// Secondary-index memory — hash / bitmap / sorted / composite.
    IndexMemory,
    /// WAL group-commit queue and writer buffers.
    WalBuffers,
    /// Owned result and serialized query buffers, retained until their last owner drops.
    QueryBuffers,
}

/// Every pool, in the order `red.stats` reports them.
pub const MEMORY_POOLS: [MemoryPool; MEMORY_POOL_COUNT] = [
    MemoryPool::PageCache,
    MemoryPool::BlobCacheL1,
    MemoryPool::SegmentArena,
    MemoryPool::IndexMemory,
    MemoryPool::WalBuffers,
    MemoryPool::QueryBuffers,
];

/// Number of pools. Arrays are indexed by [`MemoryPool::index`].
pub const MEMORY_POOL_COUNT: usize = 6;

impl MemoryPool {
    /// Stable label echoed by the boot log and the `red.stats` budget section.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PageCache => "page_cache",
            Self::BlobCacheL1 => "blob_cache_l1",
            Self::SegmentArena => "segment_arena",
            Self::IndexMemory => "index_memory",
            Self::WalBuffers => "wal_buffers",
            Self::QueryBuffers => "query_buffers",
        }
    }

    /// Dense index into the share and usage arrays.
    pub const fn index(self) -> usize {
        match self {
            Self::PageCache => 0,
            Self::BlobCacheL1 => 1,
            Self::SegmentArena => 2,
            Self::IndexMemory => 3,
            Self::WalBuffers => 4,
            Self::QueryBuffers => 5,
        }
    }
}

/// The single allocation policy: named fractions per pool, profile-adjustable.
///
/// No subsystem computes its own fraction. Adding a pool means adding a
/// fraction here and taking it from another pool or from the reserve — which
/// is the point: the tradeoff is visible in one place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetSharePolicy {
    basis_points: [u32; MEMORY_POOL_COUNT],
}

/// Server-side profiles: the segment arena *is* the database (RAM-resident
/// store), the page cache backs the paged tier and the B+ trees over it.
/// The unnamed remainder (5%) absorbs plan caches, connection state and
/// allocator slack — everything that is not a governed pool.
const DEFAULT_POLICY: BudgetSharePolicy = BudgetSharePolicy {
    basis_points: [
        2_000, // page_cache
        1_500, // blob_cache_l1
        4_000, // segment_arena
        1_000, // index_memory
        500,   // wal_buffers
        500,   // query_buffers
    ],
};

/// Serverless: boundedness is a survival contract, not a tuning preference
/// (ADR 0038 §1). A cold function instance has a small budget and a short
/// life, and live rows are already RAM-resident in `SegmentArena`, so
/// `page_cache` only needs a modest working set for headers, freelist and
/// cold paged lookups while the unnamed reserve absorbs slack cleanly.
const SERVERLESS_POLICY: BudgetSharePolicy = BudgetSharePolicy {
    basis_points: [
        250,   // page_cache (~6.4 MiB / ~409 pages at 256 MiB serverless budget)
        1_000, // blob_cache_l1
        4_000, // segment_arena
        1_000, // index_memory
        500,   // wal_buffers
        1_000, // query_buffers
    ],
};

/// Big-RAM mid tier (`4 GiB <= budget < 16 GiB`, `M-14` Pillar 4): shifts
/// idle RAM into the sharded lock-free `PageCache` (`45%`) and L2/query caches
/// (`10%`) while preserving `5%` unnamed headroom (`Σ = 9,500 bp <= 10,000`).
const BIG_RAM_MID_POLICY: BudgetSharePolicy = BudgetSharePolicy {
    basis_points: [
        4_500, // page_cache (45%)
        500,   // blob_cache_l1 (5%)
        2_000, // segment_arena (20%)
        800,   // index_memory (8%)
        700,   // wal_buffers (7%)
        1_000, // query_buffers (10%)
    ],
};

/// Big-RAM server tier (`budget >= 16 GiB`, e.g., `32 GiB` / `128 GiB`, `M-14`
/// Pillar 4): scales `PageCache` up to `65%` and query/L2 cache up to `15%` so
/// large-memory servers behave like true in-RAM monsters while elastic pool
/// borrowing still lets write-heavy or blob-heavy bursts borrow unused headroom
/// safely (`Σ = 9,500 bp <= 10,000`).
const BIG_RAM_LARGE_POLICY: BudgetSharePolicy = BudgetSharePolicy {
    basis_points: [
        6_500, // page_cache (65%)
        100,   // blob_cache_l1 (1%)
        800,   // segment_arena (8%)
        400,   // index_memory (4%)
        200,   // wal_buffers (2%)
        1_500, // query_buffers (15%)
    ],
};

const BIG_RAM_MID_THRESHOLD_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const BIG_RAM_LARGE_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024 * 1024;

impl BudgetSharePolicy {
    /// The one policy for a deployment profile.
    pub const fn for_profile(profile: DeployProfile) -> Self {
        match profile {
            DeployProfile::Serverless => SERVERLESS_POLICY,
            DeployProfile::Embedded | DeployProfile::PrimaryReplica | DeployProfile::Cluster => {
                DEFAULT_POLICY
            }
        }
    }

    /// Big-RAM-aware share policy (`M-14` Pillar 4): preserves razor-lean
    /// defaults for Serverless (`256 MiB`) and small `< 4 GiB` containers
    /// (such as Raspberry Pi 4), and scales `PageCache` up to `65%` and
    /// `QueryBuffers` up to `15%` when `budget_bytes >= 4 GiB`.
    pub const fn for_profile_and_budget(profile: DeployProfile, budget_bytes: u64) -> Self {
        match profile {
            DeployProfile::Serverless => SERVERLESS_POLICY,
            DeployProfile::Embedded | DeployProfile::PrimaryReplica | DeployProfile::Cluster => {
                if budget_bytes >= BIG_RAM_LARGE_THRESHOLD_BYTES {
                    BIG_RAM_LARGE_POLICY
                } else if budget_bytes >= BIG_RAM_MID_THRESHOLD_BYTES {
                    BIG_RAM_MID_POLICY
                } else {
                    DEFAULT_POLICY
                }
            }
        }
    }

    /// This pool's fraction of the budget, in basis points.
    pub const fn basis_points(&self, pool: MemoryPool) -> u32 {
        self.basis_points[pool.index()]
    }

    /// Sum of every pool's fraction. Never exceeds [`BASIS_POINTS_PER_WHOLE`].
    pub fn total_basis_points(&self) -> u32 {
        self.basis_points.iter().sum()
    }

    /// The slice of the budget handed to no pool: plan caches, connection
    /// state, allocator slack.
    pub fn reserve_basis_points(&self) -> u32 {
        BASIS_POINTS_PER_WHOLE - self.total_basis_points()
    }
}

/// The resolved per-pool shares of one process budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetShares {
    budget_bytes: u64,
    policy: BudgetSharePolicy,
    share_bytes: [u64; MEMORY_POOL_COUNT],
}

impl BudgetShares {
    /// Divide a resolved budget among the pools.
    ///
    /// Integer division comes *first* (`budget / 10_000` then `* basis_points`)
    /// for two reasons: `budget * basis_points` overflows `u64` for budgets
    /// above ~1.8 EiB, and dividing first makes Σ(shares) ≤ budget an identity
    /// rather than a rounding accident. The cost is at most 9_999 bytes of
    /// unallocated remainder per pool.
    pub fn resolve(budget: MemoryBudget, profile: DeployProfile) -> Self {
        Self::resolve_with_policy(budget, BudgetSharePolicy::for_profile(profile))
    }

    /// Divide a resolved budget using Big-RAM auto-scaling (`>= 4 GiB` scales
    /// `PageCache` up to `65%` and `QueryBuffers` up to `15%`, while keeping
    /// `< 4 GiB` and Serverless strictly bounded).
    pub fn resolve_adaptive(budget: MemoryBudget, profile: DeployProfile) -> Self {
        let policy = BudgetSharePolicy::for_profile_and_budget(profile, budget.resolved_bytes);
        let mut shares = Self::resolve_with_policy(budget, policy);
        if policy == BIG_RAM_MID_POLICY {
            shares.keep_new_rows_of(&DEFAULT_POLICY, BIG_RAM_MID_THRESHOLD_BYTES);
        } else if policy == BIG_RAM_LARGE_POLICY {
            shares.keep_new_rows_of(&BIG_RAM_MID_POLICY, BIG_RAM_LARGE_THRESHOLD_BYTES);
        }
        shares
    }

    /// Carry the previous arena ceiling across a policy change. Only move the
    /// increase in query buffers and then page cache above their old ceilings.
    /// Pressure and admission still apply to the resulting shares.
    fn keep_new_rows_of(&mut self, below: &BudgetSharePolicy, limit: u64) {
        let at_limit = |pool: MemoryPool| {
            limit / u64::from(BASIS_POINTS_PER_WHOLE) * u64::from(below.basis_points(pool))
        };
        let arena = MemoryPool::SegmentArena;
        let floor = at_limit(arena);
        for donor in [MemoryPool::QueryBuffers, MemoryPool::PageCache] {
            let missing = floor.saturating_sub(self.share_bytes(arena));
            if missing == 0 {
                break;
            }
            let spare = self.share_bytes(donor).saturating_sub(at_limit(donor));
            // Both operations are bounded, even if the policies change.
            let transfer = missing.min(spare);
            self.share_bytes[donor.index()] -= transfer;
            self.share_bytes[arena.index()] += transfer;
        }
        debug_assert!(self.share_bytes(arena) >= floor);
    }

    fn resolve_with_policy(budget: MemoryBudget, policy: BudgetSharePolicy) -> Self {
        // Pair assertion: the policy claims a positive but not-more-than-whole
        // fraction of the budget. Both halves, because a policy summing to 0
        // is as broken as one summing to 12_000 and neither is caught by the
        // other check.
        assert!(
            policy.total_basis_points() > 0,
            "invariant: budget share policy must claim some of the budget"
        );
        assert!(
            policy.total_basis_points() <= BASIS_POINTS_PER_WHOLE,
            "invariant: Σ(share fractions) = {} bp exceeds the whole budget ({BASIS_POINTS_PER_WHOLE} bp)",
            policy.total_basis_points()
        );

        let budget_bytes = budget.resolved_bytes;
        assert!(
            budget_bytes > 0,
            "invariant: the resolved budget is strictly positive (ADR 0073 §1: no unlimited mode)"
        );

        let per_basis_point = budget_bytes / u64::from(BASIS_POINTS_PER_WHOLE);
        let mut share_bytes = [0_u64; MEMORY_POOL_COUNT];
        for pool in MEMORY_POOLS {
            share_bytes[pool.index()] = per_basis_point * u64::from(policy.basis_points(pool));
        }

        let shares = Self {
            budget_bytes,
            policy,
            share_bytes,
        };

        // The property this whole module exists to guarantee, asserted at boot
        // rather than assumed. Its negative space too: the shares are not all
        // zero unless the budget itself is smaller than a basis point.
        assert!(
            shares.total_share_bytes() <= budget_bytes,
            "invariant: Σ(shares) = {} exceeds budget {budget_bytes}",
            shares.total_share_bytes()
        );
        assert!(
            shares.total_share_bytes() > 0 || budget_bytes < u64::from(BASIS_POINTS_PER_WHOLE),
            "invariant: a budget of {budget_bytes} bytes must reach the pools"
        );

        shares
    }

    /// The budget these shares divide.
    pub fn budget_bytes(&self) -> u64 {
        self.budget_bytes
    }

    /// The policy that produced these shares, before new rows got their minimum
    /// ([`Self::resolve_adaptive`]).
    pub fn policy(&self) -> BudgetSharePolicy {
        self.policy
    }

    /// This pool's slice of the budget.
    pub fn share_bytes(&self, pool: MemoryPool) -> u64 {
        self.share_bytes[pool.index()]
    }

    /// Σ(shares). Never exceeds [`Self::budget_bytes`].
    pub fn total_share_bytes(&self) -> u64 {
        self.share_bytes.iter().sum()
    }

    /// Page-cache slot count: the share divided by the fixed page size.
    ///
    /// Clamped to the cache's structural minimum. A budget small enough to hit
    /// the clamp buys a page cache slightly larger than its share; that is
    /// visible in `red.stats` as `used_bytes > share_bytes` and, per ADR 0073
    /// §4, is the enforcement slice's problem, not this one's.
    pub fn page_cache_slots(&self) -> usize {
        let slots = self.share_bytes(MemoryPool::PageCache) / PAGE_CACHE_PAGE_SIZE_BYTES;
        usize::try_from(slots)
            .unwrap_or(usize::MAX)
            .max(MIN_CACHE_CAPACITY)
    }

    /// Blob Cache L1 byte ceiling: the RAM tier's share, verbatim.
    pub fn blob_cache_l1_bytes(&self) -> usize {
        usize::try_from(self.share_bytes(MemoryPool::BlobCacheL1)).unwrap_or(usize::MAX)
    }

    /// Emit one boot log line per pool naming its share. Guarded so a process
    /// that opens several runtimes still logs exactly once, matching
    /// `memory_budget::log_resolved_once`.
    pub fn log_once(&self) {
        static LOGGED: Once = Once::new();
        LOGGED.call_once(|| {
            for pool in MEMORY_POOLS {
                tracing::info!(
                    pool = pool.as_str(),
                    share_bytes = self.share_bytes(pool),
                    basis_points = self.share_bytes(pool) / (self.budget_bytes / 10_000).max(1),
                    budget_bytes = self.budget_bytes,
                    "memory budget share assigned"
                );
            }
            tracing::info!(
                total_share_bytes = self.total_share_bytes(),
                reserve_basis_points = self.policy.reserve_basis_points(),
                budget_bytes = self.budget_bytes,
                "memory budget shares resolved"
            );
        });
    }
}

/// One pool's row in the shared accounting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolUsage {
    pub pool: MemoryPool,
    pub share_bytes: u64,
    pub used_bytes: u64,
}

/// Extended per-pool elastic-borrowing view surfaced to `/metrics` & `red.stats`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticPoolSnapshot {
    pub pool: MemoryPool,
    pub share_bytes: u64,
    pub floor_bytes: u64,
    pub used_bytes: u64,
    pub borrowed_bytes: u64,
    pub elastic_ceiling_bytes: u64,
}

/// Process-level enforcement counters surfaced by `red.stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryEnforcementSnapshot {
    pub admissions_denied: u64,
    pub pressure_reclamations_triggered: u64,
    pub pressure_bytes_reclaimed: u64,
    pub high_water_bytes: u64,
}

/// The one shared accounting pool: fixed shares, live usage.
///
/// Usage is a relaxed atomic per pool. Reporting is a single store or
/// fetch-add — no allocation, no lock, nothing a read hot path has to wait on.
/// Relaxed is the right ordering because the counters are observability, not
/// synchronisation: no other memory is published through them.
#[derive(Debug)]
pub struct MemoryAccounting {
    accounting_id: u64,
    budget: MemoryBudget,
    shares: BudgetShares,
    elastic_borrowing_enabled: bool,
    effective_ledger_slack_bytes: u64,
    governor_reserve_bp: PaddedAtomicU64,
    governor_borrowing_paused: AtomicBool,
    // Soft working-set targets only. Admission always uses the original budget.
    working_set_quarters: PaddedAtomicU64,
    used_bytes: [PaddedAtomicU64; MEMORY_POOL_COUNT],
    /// Thread-striped counters for owned `QueryBuffers` reservations
    /// (`B-105`), keeping exact live byte accounting with zero cross-core
    /// atomic contention across concurrent point-read workers. Heap-boxed to
    /// keep `MemoryAccounting::from_shares` stack footprint minimal.
    query_buffer_stripes: Box<[QueryBufferStripe]>,
    /// Largest number of query-buffer bytes seen released without a charge.
    query_buffer_over_released_bytes: AtomicU64,
    admissions_denied: PaddedAtomicU64,
    pressure_reclamations_triggered: PaddedAtomicU64,
    pressure_bytes_reclaimed: PaddedAtomicU64,
    high_water_bytes: PaddedAtomicU64,
    ledger_flushes_total: PaddedAtomicU64,
    // Owned disposable elastic acceleration bytes (live + free + retired/pinned
    // tiles + auxiliary metadata/scratch). Charged before allocation, released
    // exactly once, and never overwritten by sampled storage refreshes (`M-14` S3).
    elastic_accel_bytes: PaddedAtomicU64,
    // Lazily initialized unified disposable `64 KiB` slab pool and SQL
    // projection accelerator, linked back via `Weak<MemoryAccounting>` (acyclic).
    elastic_slab_pool: OnceLock<Arc<crate::storage::elastic_slab::ElasticSlabPool>>,
    elastic_sql_projections:
        OnceLock<Arc<crate::storage::elastic_projection::ElasticSqlProjectionCache>>,
    // Single authoritative lock-free committed-bytes ledger equal to
    // `admission_non_query_bytes + used_bytes[QueryBuffers] + elastic_accel_bytes + tls_leased_bytes`
    // (`M-14` Part 3 + `B-105`). `try_charge_query_buffer` / `release_query_buffer`
    // linearize directly on this ledger without acquiring `admission_non_query_bytes`,
    // and large budgets (`> 256 MiB`, `>= 25%` free headroom) satisfy small
    // `<= 256 KiB` reservations from a bounded per-thread lease with zero
    // cross-core CAS traffic while preserving strict `<= budget` conservation.
    admission_committed_bytes: SharedCommittedBytes,
    // Sampled storage plus outstanding mutation growth. This short ledger lock
    // serializes storage sample reconciliations and mutation/elastic writers;
    // it never covers sampling or storage access, and read-side query buffer
    // admission never acquires it.
    admission_non_query_bytes: parking_lot::Mutex<u64>,
}

impl Drop for MemoryAccounting {
    fn drop(&mut self) {
        self.admission_committed_bytes.close();
    }
}

impl MemoryAccounting {
    /// Build the pool from a resolved budget and the profile's policy.
    pub fn new(budget: MemoryBudget, profile: DeployProfile) -> Self {
        Self::from_shares(budget, BudgetShares::resolve(budget, profile))
    }

    /// Build the pool from shares already resolved (and already asserted).
    pub fn from_shares(budget: MemoryBudget, shares: BudgetShares) -> Self {
        assert_eq!(
            budget.resolved_bytes, shares.budget_bytes,
            "invariant: accounting shares must divide this process's budget"
        );
        // Serverless strictly enforces static per-pool bounds (ADR 0038 §1).
        let elastic_borrowing_enabled = shares.policy() != SERVERLESS_POLICY;
        // Scale per-thread ledger slack down cleanly for tiny budgets and
        // disable slack on Serverless so strict per-pool bounds never overshoot.
        let effective_ledger_slack_bytes = if !elastic_borrowing_enabled
            || budget.resolved_bytes < 2 * THREAD_LEDGER_SLACK_BYTES
        {
            0
        } else {
            (budget.resolved_bytes / 64).min(THREAD_LEDGER_SLACK_BYTES)
        };
        let accounting_id = NEXT_ACCOUNTING_ID.fetch_add(1, Ordering::Relaxed);
        Self {
            accounting_id,
            budget,
            shares,
            elastic_borrowing_enabled,
            effective_ledger_slack_bytes,
            governor_reserve_bp: PaddedAtomicU64::new(2_000),
            governor_borrowing_paused: AtomicBool::new(false),
            working_set_quarters: PaddedAtomicU64::new(4),
            used_bytes: std::array::from_fn(|_| PaddedAtomicU64::new(0)),
            query_buffer_stripes: (0..QUERY_BUFFER_STAT_STRIPES)
                .map(|_| QueryBufferStripe::default())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            query_buffer_over_released_bytes: AtomicU64::new(0),
            admissions_denied: PaddedAtomicU64::new(0),
            pressure_reclamations_triggered: PaddedAtomicU64::new(0),
            pressure_bytes_reclaimed: PaddedAtomicU64::new(0),
            high_water_bytes: PaddedAtomicU64::new(0),
            ledger_flushes_total: PaddedAtomicU64::new(0),
            elastic_accel_bytes: PaddedAtomicU64::new(0),
            elastic_slab_pool: OnceLock::new(),
            elastic_sql_projections: OnceLock::new(),
            admission_committed_bytes: SharedCommittedBytes::new(accounting_id),
            admission_non_query_bytes: parking_lot::Mutex::new(0),
        }
    }

    /// Active per-thread `LEDGER_SLACK` threshold in bytes (`1 MiB` on normal
    /// server budgets `>= 64 MiB`, `0` on Serverless or tiny `< 2 MiB` budgets).
    #[inline]
    pub fn effective_ledger_slack_bytes(&self) -> u64 {
        self.effective_ledger_slack_bytes
    }

    /// Total thread-local ledger flushes committed to shared pool atomics.
    #[inline]
    pub fn ledger_flushes_total(&self) -> u64 {
        self.ledger_flushes_total.load(Ordering::Relaxed)
    }

    /// Create an RAII scope guard that flushes this thread's batched ledger
    /// deltas when dropped at request or batch completion.
    #[inline]
    pub fn thread_ledger_guard(&self) -> ThreadLedgerGuard<'_> {
        ThreadLedgerGuard { accounting: self }
    }

    /// Whether elastic pool borrowing is enabled for this profile (`false` on Serverless).
    pub fn elastic_borrowing_enabled(&self) -> bool {
        self.elastic_borrowing_enabled
    }

    /// Whether the runtime hardware governor has temporarily paused new elastic
    /// borrowing due to host/cgroup pressure (always `true` on Serverless).
    pub fn elastic_borrowing_paused(&self) -> bool {
        !self.elastic_borrowing_enabled || self.governor_borrowing_paused.load(Ordering::Relaxed)
    }

    /// Apply a live posture update from [`crate::utils::HardwareGovernor`].
    ///
    /// Clamps `reserve_bp` to `[1_000, 4_000]` (10%..40%) so neither aggressive
    /// greedy mode nor yielding mode can violate safety headroom. Serverless
    /// profiles remain strictly non-borrowing regardless of posture.
    pub fn apply_governor_posture(&self, reserve_bp: u64, pause_borrowing: bool) {
        let clamped_bp = reserve_bp.clamp(1_000, 4_000);
        self.governor_reserve_bp
            .store(clamped_bp, Ordering::Relaxed);
        self.governor_borrowing_paused.store(
            !self.elastic_borrowing_enabled || pause_borrowing,
            Ordering::Relaxed,
        );
    }

    /// Hard headroom reserved for OS, Tokio/gRPC state, and checkpoint/snapshot
    /// scratch that elastic pool borrowing may never consume.
    ///
    /// Scales dynamically with the runtime hardware governor's reserve posture
    /// (default 20% capped at `256 MiB`, tightening to 15% in solo `Greedy`
    /// mode and widening to 30% capped at `384 MiB` in `Yielding` mode), while
    /// never dropping below the policy's static reserve.
    pub fn elastic_reserve_bytes(&self) -> u64 {
        const MAX_STANDARD_RESERVE: u64 = 256 * 1024 * 1024;
        const MAX_YIELDING_RESERVE: u64 = 384 * 1024 * 1024;
        let policy_reserve = self
            .budget
            .resolved_bytes
            .saturating_sub(self.shares.total_share_bytes());
        let reserve_bp = self.governor_reserve_bp.load(Ordering::Relaxed);
        let cap = if reserve_bp > 2_000 {
            MAX_YIELDING_RESERVE
        } else {
            MAX_STANDARD_RESERVE
        };
        let dynamic_reserve =
            ((u128::from(self.budget.resolved_bytes) * u128::from(reserve_bp)) / 10_000) as u64;
        policy_reserve.max(dynamic_reserve.min(cap))
    }

    /// Guaranteed minimum floor for `pool` (25% of its nominal share) that
    /// other pools may never borrow away while `pool` is dormant.
    pub fn floor_bytes(&self, pool: MemoryPool) -> u64 {
        self.share_bytes(pool) / 4
    }

    /// Live ceiling for `pool` including unused capacity safely borrowable from
    /// idle sibling pools while preserving every pool's guaranteed floor and
    /// [`Self::elastic_reserve_bytes`].
    pub fn elastic_ceiling_bytes(&self, pool: MemoryPool) -> u64 {
        let share = self.share_bytes(pool);
        if self.elastic_borrowing_paused() {
            return share;
        }
        let usable_global = self
            .budget
            .resolved_bytes
            .saturating_sub(self.elastic_reserve_bytes());
        let committed_by_others: u64 = MEMORY_POOLS
            .iter()
            .filter(|&&other| other != pool)
            .map(|&other| self.used_bytes(other).max(self.floor_bytes(other)))
            .fold(0, u64::saturating_add);
        let elastic_limit = usable_global.saturating_sub(committed_by_others);
        share.max(elastic_limit)
    }

    /// Bytes `pool` is currently borrowing above its nominal share and should
    /// shed first when memory pressure rises.
    pub fn reclaimable_elastic_bytes(&self, pool: MemoryPool) -> u64 {
        self.used_bytes(pool).saturating_sub(self.share_bytes(pool))
    }

    /// Atomically attempt to charge `bytes` to `pool` using elastic borrowing
    /// from idle sibling pools while strictly maintaining
    /// `Σ(used) ≤ budget - elastic_reserve_bytes` and respecting outstanding
    /// admission reservations and owned elastic acceleration bytes.
    pub fn try_borrow_elastic(&self, pool: MemoryPool, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        if self.elastic_borrowing_paused() {
            return false;
        }
        let _non_query = self.admission_non_query_bytes.lock();
        let usable_global = self
            .budget
            .resolved_bytes
            .saturating_sub(self.elastic_reserve_bytes());
        let Some(projected_pool) = self.used_bytes(pool).checked_add(bytes) else {
            return false;
        };
        if projected_pool > self.elastic_ceiling_bytes(pool) {
            return false;
        }
        let committed = self.admission_committed_bytes.load(Ordering::Acquire);
        let baseline = self.total_used_bytes().max(committed);
        let Some(projected_total) = baseline.checked_add(bytes) else {
            return false;
        };
        if projected_total > usable_global {
            return false;
        }
        self.charge(pool, bytes);
        self.observe_total_used(projected_total);
        true
    }

    /// Live owned bytes charged to disposable elastic accelerators (slab tiles,
    /// free-list slabs, retired/pinned tiles, metadata, and scratch).
    #[inline]
    pub fn elastic_accel_bytes(&self) -> u64 {
        self.elastic_accel_bytes.load(Ordering::Relaxed)
    }

    /// Lazily-initialized unified disposable `64 KiB` elastic slab pool bound to
    /// this accounting instance via a non-owning `Weak` reference.
    pub fn elastic_slab_pool(
        self: &Arc<Self>,
    ) -> Arc<crate::storage::elastic_slab::ElasticSlabPool> {
        Arc::clone(
            self.elastic_slab_pool
                .get_or_init(|| Arc::new(crate::storage::elastic_slab::ElasticSlabPool::new(self))),
        )
    }

    /// Lazily-initialized journal-repaired narrow SQL projection cache backed
    /// by [`Self::elastic_slab_pool`].
    pub fn elastic_sql_projections(
        self: &Arc<Self>,
    ) -> Arc<crate::storage::elastic_projection::ElasticSqlProjectionCache> {
        Arc::clone(self.elastic_sql_projections.get_or_init(|| {
            Arc::new(
                crate::storage::elastic_projection::ElasticSqlProjectionCache::new(
                    self.elastic_slab_pool(),
                ),
            )
        }))
    }

    /// Atomically reserve `bytes` of owned disposable elastic acceleration
    /// memory strictly BEFORE allocation, under the authoritative admission
    /// ledger lock without re-acquiring it.
    ///
    /// Enforces:
    /// - Elastic borrowing is active and not paused by the governor.
    /// - `elastic_accel_bytes + bytes <= cap_bytes`.
    /// - Total committed + sampled bytes + `bytes` stays strictly within
    ///   `budget - elastic_reserve_bytes`.
    /// - Every sibling pool's guaranteed floor remains protected.
    pub(crate) fn try_reserve_elastic_accel(&self, bytes: u64, cap_bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        if cap_bytes == 0 || self.elastic_borrowing_paused() {
            return false;
        }
        let _non_query = self.admission_non_query_bytes.lock();
        let current_accel = self.elastic_accel_bytes.load(Ordering::Relaxed);
        let Some(projected_accel) = current_accel.checked_add(bytes) else {
            return false;
        };
        if projected_accel > cap_bytes {
            return false;
        }
        let usable_global = self
            .budget
            .resolved_bytes
            .saturating_sub(self.elastic_reserve_bytes());
        let sibling_floors: u64 = MEMORY_POOLS
            .iter()
            .map(|&pool| self.used_bytes(pool).max(self.floor_bytes(pool)))
            .fold(0, u64::saturating_add);
        if sibling_floors.saturating_add(projected_accel) > usable_global {
            return false;
        }
        let total_used = self.total_used_bytes();
        let mut committed = self.admission_committed_bytes.load(Ordering::Acquire);
        let projected_total = loop {
            let baseline = total_used.max(committed);
            let Some(projected_total) = baseline.checked_add(bytes) else {
                return false;
            };
            if projected_total > usable_global {
                return false;
            }
            let Some(next_committed) = committed.checked_add(bytes) else {
                return false;
            };
            match self.admission_committed_bytes.compare_exchange_weak(
                committed,
                next_committed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break projected_total,
                Err(actual) => committed = actual,
            }
        };
        self.elastic_accel_bytes.fetch_add(bytes, Ordering::Release);
        self.observe_total_used(projected_total);
        true
    }

    /// Release `bytes` of owned disposable elastic acceleration memory.
    /// Charged once before allocation and released strictly once on free/drop.
    pub(crate) fn release_elastic_accel(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let prev_accel = self.elastic_accel_bytes.fetch_sub(bytes, Ordering::AcqRel);
        assert!(
            prev_accel >= bytes,
            "elastic acceleration credit released once"
        );
        let prev_committed = self
            .admission_committed_bytes
            .fetch_sub(bytes, Ordering::Release);
        debug_assert!(
            prev_committed >= bytes,
            "admission committed ledger underflow on elastic accel release"
        );
    }

    /// Snapshot live telemetry from the unified elastic slab pool without
    /// initializing it when unused.
    pub fn elastic_slab_pool_stats(
        &self,
    ) -> Option<crate::storage::elastic_slab::ElasticSlabPoolStats> {
        self.elastic_slab_pool.get().map(|pool| pool.stats())
    }

    pub(super) fn initialized_sql_projections(
        &self,
    ) -> Option<&Arc<crate::storage::elastic_projection::ElasticSqlProjectionCache>> {
        self.elastic_sql_projections.get()
    }

    /// Snapshot live telemetry from the elastic SQL projection cache without
    /// initializing it when unused.
    pub fn elastic_sql_projection_stats(
        &self,
    ) -> Option<crate::storage::elastic_projection::ElasticSqlProjectionStats> {
        self.initialized_sql_projections()
            .map(|cache| cache.stats())
    }

    /// Apply a live pressure/headroom update to any initialized disposable
    /// elastic accelerators without initializing them when unused.
    ///
    /// When nominal RAM is healthy (`quarters == 4`, `!governor_trim`,
    /// `!paused`) but Linux cgroup v2 `workingset_refault_file` advanced,
    /// idle/free `64 KiB` slabs are returned to the OS FIRST before evicting
    /// any live hot projections.
    pub(crate) fn shed_elastic_accelerators_under_pressure(
        &self,
        quarters: u64,
        external_usage: Option<(u64, u64)>,
        governor_trim: bool,
        file_refault_delta: u64,
    ) -> u64 {
        let paused = self.elastic_borrowing_paused();
        let hard_pressure = governor_trim || paused || quarters < 4;
        if hard_pressure {
            if let Some(projections) = self.elastic_sql_projections.get() {
                projections.shed_under_pressure(quarters, governor_trim || paused);
            }
        }
        let Some(pool) = self.elastic_slab_pool.get() else {
            return 0;
        };
        let reclaimed = if !hard_pressure && file_refault_delta > 0 {
            pool.shed_free_slabs_on_file_refault()
        } else {
            pool.apply_pressure(quarters, external_usage, governor_trim, paused)
        };
        if reclaimed > 0 {
            self.record_pressure_reclamation(reclaimed);
        }
        reclaimed
    }

    /// Snapshot every pool's nominal share, floor, live usage, borrowed surplus,
    /// and current elastic ceiling.
    pub fn elastic_snapshot(&self) -> [ElasticPoolSnapshot; MEMORY_POOL_COUNT] {
        MEMORY_POOLS.map(|pool| {
            let share_bytes = self.share_bytes(pool);
            let used_bytes = self.used_bytes(pool);
            ElasticPoolSnapshot {
                pool,
                share_bytes,
                floor_bytes: self.floor_bytes(pool),
                used_bytes,
                borrowed_bytes: used_bytes.saturating_sub(share_bytes),
                elastic_ceiling_bytes: self.elastic_ceiling_bytes(pool),
            }
        })
    }

    /// The budget this process runs under.
    pub fn budget(&self) -> MemoryBudget {
        self.budget
    }

    /// The shares this pool accounts against.
    pub fn shares(&self) -> BudgetShares {
        self.shares
    }

    pub(crate) fn working_set_quarters(&self) -> u64 {
        self.working_set_quarters.load(Ordering::Relaxed)
    }

    pub(crate) fn set_working_set_quarters(&self, quarters: u64) {
        assert!((1..=4).contains(&quarters));
        self.working_set_quarters.store(quarters, Ordering::Relaxed);
        if quarters < 4 {
            // Under memory pressure, instruct threads to return idle TLS
            // query-buffer leases back to the global admission ledger.
            self.admission_committed_bytes.bump_epoch();
        }
    }

    pub(crate) fn working_set_target(&self, ceiling: u64) -> u64 {
        // Divide last so small limits round down only once.
        (u128::from(ceiling) * u128::from(self.working_set_quarters()) / 4) as u64
    }

    /// Overwrite a pool's live usage. The reporting shape for pools whose
    /// footprint is a measured total rather than a running delta.
    pub fn report(&self, pool: MemoryPool, bytes: u64) {
        let id = self.accounting_id;
        let idx = pool.index();
        THREAD_LEDGER.with(|cell| {
            let mut ledger = cell.borrow_mut();
            if ledger.accounting_id == id {
                ledger.deltas[idx] = 0;
            }
        });
        self.used_bytes[idx].store(bytes, Ordering::Relaxed);
    }

    /// Charge `bytes` to a pool. One relaxed fetch-add on a 128-byte-padded atomic.
    /// Query buffers also count towards admission at once; the other pools reach
    /// it through `reconcile_non_query_admission`.
    pub fn charge(&self, pool: MemoryPool, bytes: u64) {
        self.used_bytes[pool.index()].fetch_add(bytes, Ordering::Relaxed);
        if pool == MemoryPool::QueryBuffers {
            self.admission_committed_bytes
                .fetch_add(bytes, Ordering::AcqRel);
        }
    }

    /// Return `bytes` to a pool, saturating at zero.
    ///
    /// Saturation rather than wrap: a double-release is a programmer error the
    /// enforcement slice will assert on, but until then an accounting counter
    /// underflowing to 18 exabytes would make `red.stats` lie spectacularly.
    pub fn release(&self, pool: MemoryPool, bytes: u64) {
        let slot = &self.used_bytes[pool.index()];
        let used = slot.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            Some(used.saturating_sub(bytes))
        });
        if pool == MemoryPool::QueryBuffers {
            let released = used.map_or(0, |used| used.min(bytes));
            self.admission_committed_bytes
                .fetch_sub(released, Ordering::AcqRel);
        }
    }

    /// High-concurrency hot-path charge backed by per-thread `±1 MiB`
    /// `LEDGER_SLACK`. Accumulates in thread-local storage and only hits the
    /// shared 128-byte-padded atomic when `|delta| >= effective_ledger_slack_bytes`
    /// or when [`Self::flush_thread_ledger`] / [`ThreadLedgerGuard`] flushes.
    pub fn charge_batched(&self, pool: MemoryPool, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let slack = self.effective_ledger_slack_bytes;
        if slack == 0 {
            self.charge(pool, bytes);
            return;
        }
        if bytes >= slack {
            let prev = self.take_thread_delta(pool);
            if prev != 0 {
                self.apply_signed_delta(pool, prev);
                self.ledger_flushes_total.fetch_add(1, Ordering::Relaxed);
            }
            self.charge(pool, bytes);
            return;
        }
        let flush_delta = THREAD_LEDGER.with(|cell| {
            let mut ledger = cell.borrow_mut();
            let deltas = ledger.slot_for(self.accounting_id);
            let entry = &mut deltas[pool.index()];
            *entry = entry.saturating_add(bytes as i64);
            if entry.unsigned_abs() >= slack {
                Some(std::mem::replace(entry, 0))
            } else {
                None
            }
        });
        if let Some(delta) = flush_delta {
            self.apply_signed_delta(pool, delta);
            self.ledger_flushes_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// High-concurrency hot-path release paired with [`Self::charge_batched`].
    /// Intra-request charge/release pairs cancel out in thread-local storage
    /// with zero cross-core atomic bus traffic.
    pub fn release_batched(&self, pool: MemoryPool, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let slack = self.effective_ledger_slack_bytes;
        if slack == 0 {
            self.release(pool, bytes);
            return;
        }
        if bytes >= slack {
            let prev = self.take_thread_delta(pool);
            if prev != 0 {
                self.apply_signed_delta(pool, prev);
                self.ledger_flushes_total.fetch_add(1, Ordering::Relaxed);
            }
            self.release(pool, bytes);
            return;
        }
        let flush_delta = THREAD_LEDGER.with(|cell| {
            let mut ledger = cell.borrow_mut();
            let deltas = ledger.slot_for(self.accounting_id);
            let entry = &mut deltas[pool.index()];
            *entry = entry.saturating_sub(bytes as i64);
            if entry.unsigned_abs() >= slack {
                Some(std::mem::replace(entry, 0))
            } else {
                None
            }
        });
        if let Some(delta) = flush_delta {
            self.apply_signed_delta(pool, delta);
            self.ledger_flushes_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Flush all buffered per-thread `LEDGER_SLACK` deltas (and any idle TLS
    /// query-buffer headroom lease) for this accounting instance into the shared
    /// 128-byte-padded pool atomics. Returns the number of pools that had
    /// non-zero deltas flushed.
    pub fn flush_thread_ledger(&self) -> usize {
        let id = self.accounting_id;
        QUERY_BUFFER_TLS_LEASE.with(|cell| {
            cell.borrow_mut().drain_if_matching(id);
        });
        let deltas = THREAD_LEDGER.with(|cell| {
            let mut ledger = cell.borrow_mut();
            if ledger.accounting_id != id {
                return [0i64; MEMORY_POOL_COUNT];
            }
            std::mem::replace(&mut ledger.deltas, [0i64; MEMORY_POOL_COUNT])
        });
        let mut flushed = 0usize;
        for pool in MEMORY_POOLS {
            let delta = deltas[pool.index()];
            if delta != 0 {
                self.apply_signed_delta(pool, delta);
                flushed += 1;
            }
        }
        if flushed > 0 {
            self.ledger_flushes_total.fetch_add(1, Ordering::Relaxed);
        }
        flushed
    }

    /// Live pool usage including this thread's un-flushed `LEDGER_SLACK` delta.
    pub fn used_bytes_with_local_slack(&self, pool: MemoryPool) -> u64 {
        let global = self.used_bytes(pool);
        let id = self.accounting_id;
        let local = THREAD_LEDGER.with(|cell| {
            let ledger = cell.borrow();
            if ledger.accounting_id == id {
                ledger.deltas[pool.index()]
            } else {
                0
            }
        });
        if local >= 0 {
            global.saturating_add(local as u64)
        } else {
            global.saturating_sub(local.unsigned_abs())
        }
    }

    #[inline]
    fn take_thread_delta(&self, pool: MemoryPool) -> i64 {
        let id = self.accounting_id;
        let idx = pool.index();
        THREAD_LEDGER.with(|cell| {
            let mut ledger = cell.borrow_mut();
            if ledger.accounting_id == id {
                std::mem::replace(&mut ledger.deltas[idx], 0)
            } else {
                0
            }
        })
    }

    #[inline]
    fn apply_signed_delta(&self, pool: MemoryPool, delta: i64) {
        if delta > 0 {
            self.charge(pool, delta as u64);
        } else if delta < 0 {
            self.release(pool, delta.unsigned_abs());
        }
    }

    /// Publish a completed storage sample and its still-outstanding mutation
    /// reservations. The runtime serializes samplers; owned query buffers and
    /// owned elastic acceleration reservations remain accounted in
    /// `admission_committed_bytes` and can never be overwritten by a sample.
    pub(crate) fn reconcile_non_query_admission(&self, bytes: u64) {
        let mut non_query = self.admission_non_query_bytes.lock();
        let old_bytes = *non_query;
        *non_query = bytes;
        let total = if bytes >= old_bytes {
            let delta = bytes - old_bytes;
            self.admission_committed_bytes
                .fetch_add(delta, Ordering::AcqRel)
                .saturating_add(delta)
        } else {
            let delta = old_bytes - bytes;
            let prev = self
                .admission_committed_bytes
                .fetch_sub(delta, Ordering::AcqRel);
            debug_assert!(
                prev >= delta,
                "admission committed ledger underflow on storage reconciliation"
            );
            prev.saturating_sub(delta)
        };
        self.observe_total_used(total);
        if self.budget.resolved_bytes.saturating_sub(total) < self.budget.resolved_bytes / 4 {
            self.admission_committed_bytes.bump_epoch();
        }
    }

    #[inline]
    fn tls_query_lease_eligible(&self, bytes: u64) -> bool {
        self.elastic_borrowing_enabled
            && self.budget.resolved_bytes > TLS_QUERY_BUFFER_MIN_BUDGET_BYTES
            && bytes <= TLS_QUERY_BUFFER_LEASE_BYTES
            && self.working_set_quarters() == 4
            && !self.governor_borrowing_paused.load(Ordering::Relaxed)
    }

    /// Whether a quarter of the budget stays free after `bytes` more. Never in
    /// a small container.
    #[inline]
    pub(crate) fn has_plenty_of_room(&self, bytes: u64) -> bool {
        let budget = self.budget.resolved_bytes;
        let committed = self.admission_committed_bytes.load(Ordering::Relaxed);
        budget > TLS_QUERY_BUFFER_MIN_BUDGET_BYTES
            && committed.saturating_add(bytes) <= budget - budget / 4
    }

    /// Whether a sixteenth of the budget stays free after `bytes` more, with
    /// everything booked since the last count still in the sum.
    #[inline]
    pub(crate) fn has_room_for_sure(&self, bytes: u64) -> bool {
        let budget = self.budget.resolved_bytes;
        let committed = self.admission_committed_bytes.load(Ordering::Relaxed);
        committed.saturating_add(bytes) <= budget - budget / 16
    }

    #[inline]
    fn tls_headroom_ample(&self) -> bool {
        let budget = self.budget.resolved_bytes;
        let committed = self.admission_committed_bytes.load(Ordering::Relaxed);
        budget.saturating_sub(committed) >= budget / 4
    }

    /// Live query-buffer bytes. The stripes are read one after the other while
    /// other threads change them, so a buffer that moves between threads can be
    /// missed or make the sum negative for a moment. Report that as zero.
    #[inline]
    fn query_buffer_live_bytes(&self) -> u64 {
        let live = self.query_buffer_stripes.iter().fold(0u64, |sum, stripe| {
            sum.wrapping_add(stripe.charged.load(Ordering::Relaxed))
                .wrapping_sub(stripe.released.load(Ordering::Relaxed))
        });
        u64::try_from(live as i64).unwrap_or(0)
    }

    /// Find buffers that were released more than once, and report them without
    /// stopping the server.
    ///
    /// Reads every release before the first charge. A buffer is charged before
    /// it is released, so the charge of every release seen here is seen as well.
    /// More released than charged bytes is therefore an ownership bug, never the
    /// effect of reading the stripes while other threads change them.
    fn check_query_buffer_releases(&self) {
        let sum = |counter: fn(&QueryBufferStripe) -> &AtomicU64| {
            self.query_buffer_stripes.iter().fold(0u64, |sum, stripe| {
                sum.wrapping_add(counter(stripe).load(Ordering::Acquire))
            })
        };
        let released = sum(|stripe| &stripe.released);
        let charged = sum(|stripe| &stripe.charged);
        if let Ok(excess @ 1..) = u64::try_from(released.wrapping_sub(charged) as i64) {
            let before = self
                .query_buffer_over_released_bytes
                .fetch_max(excess, Ordering::Relaxed);
            // One line each time the size doubles, not one for every reader.
            if excess.checked_ilog2() > before.checked_ilog2() {
                tracing::error!(
                    over_released_bytes = excess,
                    "query memory was released more than once; reported usage is too low"
                );
            }
        }
    }

    #[inline]
    fn record_query_buffer_charge(&self, bytes: u64) {
        self.query_buffer_stripes[current_query_buffer_stat_stripe()]
            .charged
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// `Release` pairs with the `Acquire` in [`Self::check_query_buffer_releases`].
    #[inline]
    fn record_query_buffer_release(&self, bytes: u64) {
        self.query_buffer_stripes[current_query_buffer_stat_stripe()]
            .released
            .fetch_add(bytes, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn tls_query_buffer_leased_bytes(&self) -> u64 {
        let non_query = *self.admission_non_query_bytes.lock();
        let committed = self.admission_committed_bytes.load(Ordering::Acquire);
        let accounted = non_query
            .saturating_add(self.used_bytes(MemoryPool::QueryBuffers))
            .saturating_add(self.elastic_accel_bytes());
        committed.saturating_sub(accounted)
    }

    /// Lock-free query-buffer admission (`M-14` Part 3 + `B-105`).
    ///
    /// On server budgets `> 256 MiB` with `>= 25%` free headroom and no active
    /// memory pressure, serves small `<= 256 KiB` reservations from a bounded
    /// per-thread lease (`256 KiB`) already committed against
    /// `admission_committed_bytes`, eliminating 8-core CAS contention on
    /// steady-state point-read probes. Tight `<= 256 MiB` containers,
    /// Serverless, pressured states, and low-headroom regimes bypass the TLS
    /// lease completely and linearize directly on `admission_committed_bytes`.
    #[inline]
    pub(crate) fn try_charge_query_buffer(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        if self.tls_query_lease_eligible(bytes) && self.tls_headroom_ample() {
            let epoch = self.admission_committed_bytes.epoch();
            if epoch != u64::MAX {
                let served = QUERY_BUFFER_TLS_LEASE.with(|cell| {
                    let mut lease = cell.borrow_mut();
                    let matches = lease
                        .ledger
                        .as_ref()
                        .is_some_and(|l| l.accounting_id == self.accounting_id)
                        && lease.epoch == epoch;
                    if !matches {
                        lease.drain();
                    }
                    if lease.remaining >= bytes {
                        lease.remaining -= bytes;
                        return Some(true);
                    }
                    // Refill one bounded `256 KiB` chunk from the global ledger
                    // only if ample headroom (`>= 25%`) remains after checkout.
                    let refill = TLS_QUERY_BUFFER_LEASE_BYTES.saturating_sub(lease.remaining);
                    if refill == 0 {
                        return Some(false);
                    }
                    let budget = self.budget.resolved_bytes;
                    let headroom_floor = budget / 4;
                    let mut committed = self.admission_committed_bytes.load(Ordering::Acquire);
                    loop {
                        let projected = committed.checked_add(refill)?;
                        if projected > budget || budget.saturating_sub(projected) < headroom_floor {
                            return None;
                        }
                        match self.admission_committed_bytes.compare_exchange_weak(
                            committed,
                            projected,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => {
                                self.observe_total_used(projected);
                                lease.ledger = Some(Arc::clone(&self.admission_committed_bytes.0));
                                lease.epoch = epoch;
                                lease.remaining += refill;
                                lease.remaining -= bytes;
                                return Some(true);
                            }
                            Err(actual) => committed = actual,
                        }
                    }
                });
                if served == Some(true) {
                    self.record_query_buffer_charge(bytes);
                    return true;
                }
            }
        }

        let budget = self.budget.resolved_bytes;
        let mut committed = self.admission_committed_bytes.load(Ordering::Acquire);
        loop {
            let Some(projected) = committed.checked_add(bytes) else {
                return false;
            };
            if projected > budget {
                return false;
            }
            match self.admission_committed_bytes.compare_exchange_weak(
                committed,
                projected,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.record_query_buffer_charge(bytes);
                    self.observe_total_used(projected);
                    return true;
                }
                Err(actual) => committed = actual,
            }
        }
    }

    /// Hold growth until a later sample observes its completed publication.
    pub(crate) fn try_reserve_mutation_growth(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut non_query = self.admission_non_query_bytes.lock();
        let budget = self.budget.resolved_bytes;
        let mut committed = self.admission_committed_bytes.load(Ordering::Acquire);
        let projected = loop {
            let Some(projected) = committed.checked_add(bytes) else {
                return false;
            };
            if projected > budget {
                return false;
            }
            match self.admission_committed_bytes.compare_exchange_weak(
                committed,
                projected,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break projected,
                Err(actual) => committed = actual,
            }
        };
        *non_query += bytes;
        self.observe_total_used(projected);
        if budget.saturating_sub(projected) < budget / 4 {
            self.admission_committed_bytes.bump_epoch();
        }
        true
    }

    /// Owned buffers must be charged once and released once. A mismatch is an
    /// ownership bug, not a sampled counter that can safely saturate: readers of
    /// the total count and log it, see [`Self::check_query_buffer_releases`].
    #[inline]
    pub(crate) fn release_query_buffer(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.record_query_buffer_release(bytes);
        if self.tls_query_lease_eligible(bytes) && self.tls_headroom_ample() {
            let epoch = self.admission_committed_bytes.epoch();
            if epoch != u64::MAX {
                let retained = QUERY_BUFFER_TLS_LEASE.with(|cell| {
                    let mut lease = cell.borrow_mut();
                    let matches = lease
                        .ledger
                        .as_ref()
                        .is_some_and(|l| l.accounting_id == self.accounting_id)
                        && lease.epoch == epoch;
                    if !matches {
                        lease.drain();
                    }
                    if lease.remaining.saturating_add(bytes) <= TLS_QUERY_BUFFER_LEASE_BYTES {
                        if lease.ledger.is_none() {
                            lease.ledger = Some(Arc::clone(&self.admission_committed_bytes.0));
                            lease.epoch = epoch;
                        }
                        lease.remaining += bytes;
                        true
                    } else {
                        false
                    }
                });
                if retained {
                    return;
                }
            }
        } else {
            // Headroom is tight, pressured, or ineligible: also drain any stale
            // idle TLS lease on this thread so every byte returns immediately.
            QUERY_BUFFER_TLS_LEASE.with(|cell| {
                cell.borrow_mut().drain_if_matching(self.accounting_id);
            });
        }
        self.admission_committed_bytes
            .0
            .return_query_buffer_bytes(bytes);
    }

    /// This pool's live usage.
    pub fn used_bytes(&self, pool: MemoryPool) -> u64 {
        let base = self.used_bytes[pool.index()].load(Ordering::Relaxed);
        if pool == MemoryPool::QueryBuffers {
            self.check_query_buffer_releases();
            base.saturating_add(self.query_buffer_live_bytes())
        } else {
            base
        }
    }

    /// This pool's share of the budget.
    pub fn share_bytes(&self, pool: MemoryPool) -> u64 {
        self.shares.share_bytes(pool)
    }

    /// The bytes that admission has counted: the last sample, everything
    /// reserved since, and the query buffers.
    #[inline]
    pub(crate) fn admission_committed_bytes(&self) -> u64 {
        self.admission_committed_bytes.load(Ordering::Acquire)
    }

    /// Σ(used) across every pool plus owned elastic acceleration bytes — the
    /// single process total the enforcement slice gates on.
    pub fn total_used_bytes(&self) -> u64 {
        MEMORY_POOLS.iter().map(|pool| self.used_bytes(*pool)).fold(
            self.elastic_accel_bytes.load(Ordering::Relaxed),
            u64::saturating_add,
        )
    }

    /// Σ(shares). Never exceeds the budget.
    pub fn total_share_bytes(&self) -> u64 {
        self.shares.total_share_bytes()
    }

    /// Every pool's share and usage, in [`MEMORY_POOLS`] order.
    pub fn snapshot(&self) -> [PoolUsage; MEMORY_POOL_COUNT] {
        MEMORY_POOLS.map(|pool| PoolUsage {
            pool,
            share_bytes: self.share_bytes(pool),
            used_bytes: self.used_bytes(pool),
        })
    }

    /// Record a sampled total as the shared accounting high-water mark.
    pub fn observe_total_used(&self, total: u64) {
        let mut current = self.high_water_bytes.load(Ordering::Relaxed);
        while total > current {
            match self.high_water_bytes.compare_exchange_weak(
                current,
                total,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    pub fn record_admission_denied(&self) {
        self.admissions_denied.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_pressure_reclamation(&self, reclaimed_bytes: u64) {
        self.pressure_reclamations_triggered
            .fetch_add(1, Ordering::Relaxed);
        self.pressure_bytes_reclaimed
            .fetch_add(reclaimed_bytes, Ordering::Relaxed);
    }

    pub fn enforcement_snapshot(&self) -> MemoryEnforcementSnapshot {
        MemoryEnforcementSnapshot {
            admissions_denied: self.admissions_denied.load(Ordering::Relaxed),
            pressure_reclamations_triggered: self
                .pressure_reclamations_triggered
                .load(Ordering::Relaxed),
            pressure_bytes_reclaimed: self.pressure_bytes_reclaimed.load(Ordering::Relaxed),
            high_water_bytes: self.high_water_bytes.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory_budget::MemoryBudgetSource;
    use proptest::prelude::*;

    const GIB: u64 = 1 << 30;
    const MIB: u64 = 1 << 20;

    const PROFILES: [DeployProfile; 4] = [
        DeployProfile::Embedded,
        DeployProfile::Serverless,
        DeployProfile::PrimaryReplica,
        DeployProfile::Cluster,
    ];

    fn budget(bytes: u64) -> MemoryBudget {
        MemoryBudget {
            resolved_bytes: bytes,
            source: MemoryBudgetSource::Config,
        }
    }

    #[test]
    fn every_policy_claims_at_most_the_whole_budget() {
        for profile in PROFILES {
            let policy = BudgetSharePolicy::for_profile(profile);
            assert!(policy.total_basis_points() > 0, "{profile:?}");
            assert!(
                policy.total_basis_points() <= BASIS_POINTS_PER_WHOLE,
                "{profile:?} claims {} bp",
                policy.total_basis_points()
            );
            assert!(
                policy.reserve_basis_points() > 0,
                "{profile:?} must leave an unpooled reserve for plan caches and slack"
            );
        }
    }

    /// The property: for any resolved budget across the valid range, and any
    /// profile, Σ(shares) ≤ B. Boot asserts the same thing (see `resolve`).
    #[test]
    fn sum_of_shares_never_exceeds_the_budget() {
        let budgets = [
            1,
            2,
            9_999,
            10_000,
            10_001,
            64 * MIB,
            256 * MIB,
            512 * MIB,
            GIB,
            2 * GIB,
            11 * GIB,
            1 << 40,
            1 << 50,
            u64::MAX / 2,
            u64::MAX,
        ];

        for profile in PROFILES {
            for bytes in budgets {
                let shares = BudgetShares::resolve(budget(bytes), profile);
                assert!(
                    shares.total_share_bytes() <= bytes,
                    "{profile:?} budget {bytes}: Σ(shares) = {}",
                    shares.total_share_bytes()
                );
                // Positive space too: nothing above a basis point starves.
                if bytes >= u64::from(BASIS_POINTS_PER_WHOLE) {
                    for pool in MEMORY_POOLS {
                        assert!(
                            shares.share_bytes(pool) > 0,
                            "{profile:?} budget {bytes}: {} starved",
                            pool.as_str()
                        );
                    }
                }
            }
        }
    }

    /// Exhaustive over a dense sweep — the same property, walked rather than
    /// sampled, so an off-by-one in the basis-point arithmetic cannot hide
    /// between the hand-picked budgets above.
    #[test]
    fn sum_of_shares_never_exceeds_the_budget_across_a_dense_sweep() {
        for profile in PROFILES {
            for step in 0..2_000_u64 {
                let bytes = 1 + step * 7_919; // prime stride: hits every residue mod 10_000
                let shares = BudgetShares::resolve(budget(bytes), profile);
                assert!(
                    shares.total_share_bytes() <= bytes,
                    "{profile:?} budget {bytes}: Σ(shares) = {}",
                    shares.total_share_bytes()
                );
            }
        }
    }

    #[test]
    fn doubling_the_budget_doubles_the_page_cache_slots_and_the_blob_l1_ceiling() {
        for profile in PROFILES {
            let base = BudgetShares::resolve(budget(GIB), profile);
            let doubled = BudgetShares::resolve(budget(2 * GIB), profile);

            assert_eq!(
                doubled.page_cache_slots(),
                base.page_cache_slots() * 2,
                "{profile:?} page cache slots must scale with the budget"
            );
            assert_eq!(
                doubled.blob_cache_l1_bytes(),
                base.blob_cache_l1_bytes() * 2,
                "{profile:?} blob L1 ceiling must scale with the budget"
            );
            assert_eq!(
                doubled.share_bytes(MemoryPool::SegmentArena),
                base.share_bytes(MemoryPool::SegmentArena) * 2,
            );
        }
    }

    #[test]
    fn page_cache_slots_are_the_share_divided_by_the_fixed_page_size() {
        let shares = BudgetShares::resolve(budget(10 * GIB), DeployProfile::Embedded);
        let expected = shares.share_bytes(MemoryPool::PageCache) / PAGE_CACHE_PAGE_SIZE_BYTES;
        assert_eq!(shares.page_cache_slots() as u64, expected);
        assert_eq!(PAGE_CACHE_PAGE_SIZE_BYTES, 16 * 1024);
    }

    #[test]
    fn a_budget_too_small_to_fill_a_slot_still_yields_a_usable_page_cache() {
        let shares = BudgetShares::resolve(budget(1), DeployProfile::Serverless);
        assert_eq!(shares.total_share_bytes(), 0, "nothing reaches the pools");
        assert_eq!(shares.page_cache_slots(), MIN_CACHE_CAPACITY);
        assert_eq!(shares.blob_cache_l1_bytes(), 0);
    }

    #[test]
    fn serverless_shrinks_the_caches_relative_to_the_server_profiles() {
        let serverless = BudgetShares::resolve(budget(GIB), DeployProfile::Serverless);
        let embedded = BudgetShares::resolve(budget(GIB), DeployProfile::Embedded);

        assert!(serverless.page_cache_slots() < embedded.page_cache_slots());
        assert!(serverless.blob_cache_l1_bytes() < embedded.blob_cache_l1_bytes());
        assert!(serverless.total_share_bytes() < embedded.total_share_bytes());
        assert_eq!(
            serverless.share_bytes(MemoryPool::SegmentArena),
            embedded.share_bytes(MemoryPool::SegmentArena),
            "the RAM-resident store keeps its share on every profile"
        );
    }

    #[test]
    fn the_serverless_default_budget_produces_a_bounded_blob_l1() {
        let shares = BudgetShares::resolve(
            budget(super::super::memory_budget::SERVERLESS_PROFILE_BUDGET_BYTES),
            DeployProfile::Serverless,
        );
        // The old hardcoded 256 MiB L1 would have been the *entire* serverless
        // budget on its own. That is the default this slice deletes.
        assert!(
            shares.blob_cache_l1_bytes() < crate::storage::cache::blob::DEFAULT_BLOB_L1_BYTES_MAX,
            "serverless L1 = {} bytes",
            shares.blob_cache_l1_bytes()
        );
    }

    #[test]
    fn pool_labels_are_stable_and_unique() {
        let labels: Vec<&str> = MEMORY_POOLS.iter().map(|pool| pool.as_str()).collect();
        assert_eq!(
            labels,
            vec![
                "page_cache",
                "blob_cache_l1",
                "segment_arena",
                "index_memory",
                "wal_buffers",
                "query_buffers"
            ]
        );
        let unique: std::collections::HashSet<_> = labels.iter().collect();
        assert_eq!(unique.len(), MEMORY_POOL_COUNT);

        for (position, pool) in MEMORY_POOLS.iter().enumerate() {
            assert_eq!(pool.index(), position, "{} index", pool.as_str());
        }
    }

    #[test]
    fn accounting_charges_releases_and_totals_across_pools() {
        let accounting = MemoryAccounting::new(budget(GIB), DeployProfile::Embedded);
        assert_eq!(accounting.total_used_bytes(), 0);

        accounting.charge(MemoryPool::SegmentArena, 4_096);
        accounting.charge(MemoryPool::SegmentArena, 1_024);
        accounting.charge(MemoryPool::WalBuffers, 64);
        assert_eq!(accounting.used_bytes(MemoryPool::SegmentArena), 5_120);
        assert_eq!(accounting.total_used_bytes(), 5_184);

        accounting.release(MemoryPool::SegmentArena, 1_024);
        assert_eq!(accounting.used_bytes(MemoryPool::SegmentArena), 4_096);

        accounting.report(MemoryPool::SegmentArena, 42);
        assert_eq!(accounting.used_bytes(MemoryPool::SegmentArena), 42);
        assert_eq!(accounting.total_used_bytes(), 106);
    }

    #[test]
    fn charged_query_buffers_count_towards_admission() {
        let accounting = MemoryAccounting::new(budget(64 * MIB), DeployProfile::Embedded);
        accounting.charge(MemoryPool::QueryBuffers, 64 * MIB);
        assert!(!accounting.try_charge_query_buffer(1));

        // Releasing too much returns only what was charged.
        accounting.release(MemoryPool::QueryBuffers, 65 * MIB);
        assert!(!accounting.try_charge_query_buffer(64 * MIB + 1));
        assert!(accounting.try_charge_query_buffer(64 * MIB));
        accounting.release_query_buffer(64 * MIB);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
    }

    #[test]
    fn releasing_more_than_charged_saturates_instead_of_wrapping() {
        let accounting = MemoryAccounting::new(budget(GIB), DeployProfile::Embedded);
        accounting.charge(MemoryPool::IndexMemory, 10);
        accounting.release(MemoryPool::IndexMemory, 1_000);
        assert_eq!(accounting.used_bytes(MemoryPool::IndexMemory), 0);
    }

    #[test]
    fn a_snapshot_carries_every_pool_with_its_share_and_usage() {
        let accounting = MemoryAccounting::new(budget(4 * GIB), DeployProfile::Cluster);
        accounting.report(MemoryPool::PageCache, 777);

        let snapshot = accounting.snapshot();
        assert_eq!(snapshot.len(), MEMORY_POOL_COUNT);
        assert_eq!(snapshot[0].pool, MemoryPool::PageCache);
        assert_eq!(snapshot[0].used_bytes, 777);
        assert_eq!(
            snapshot[0].share_bytes,
            accounting.share_bytes(MemoryPool::PageCache)
        );
        assert_eq!(
            snapshot.iter().map(|row| row.share_bytes).sum::<u64>(),
            accounting.total_share_bytes()
        );
        assert!(accounting.total_share_bytes() <= accounting.budget().resolved_bytes);
    }

    #[test]
    fn elastic_borrowing_uses_idle_sibling_capacity_while_protecting_floors_and_reserve() {
        let accounting = MemoryAccounting::new(budget(1 * GIB), DeployProfile::Embedded);
        assert!(accounting.elastic_borrowing_enabled());
        let reserve = accounting.elastic_reserve_bytes();
        // 20% of 1 GiB = 204.8 MiB (< 256 MiB cap), exceeding the 5% policy reserve.
        assert_eq!(reserve, (1 * GIB) / 5);

        let seg_share = accounting.share_bytes(MemoryPool::SegmentArena);
        let seg_ceiling = accounting.elastic_ceiling_bytes(MemoryPool::SegmentArena);
        assert!(
            seg_ceiling > seg_share,
            "SegmentArena should borrow idle capacity from unused sibling pools (ceiling={seg_ceiling}, share={seg_share})"
        );
        // Floors of all other pools + reserve must remain protected.
        let other_floors: u64 = MEMORY_POOLS
            .iter()
            .filter(|&&p| p != MemoryPool::SegmentArena)
            .map(|&p| accounting.floor_bytes(p))
            .sum();
        assert!(seg_ceiling + other_floors + reserve <= 1 * GIB);

        // Borrow into SegmentArena above its nominal share.
        let borrow_target = seg_share + 64 * MIB;
        assert!(accounting.try_borrow_elastic(MemoryPool::SegmentArena, borrow_target));
        assert_eq!(
            accounting.reclaimable_elastic_bytes(MemoryPool::SegmentArena),
            64 * MIB
        );
        let snap = accounting.elastic_snapshot();
        let seg_row = snap[MemoryPool::SegmentArena.index()];
        assert_eq!(seg_row.borrowed_bytes, 64 * MIB);

        // Cannot borrow past global usable budget (budget - reserve).
        let huge = 1 * GIB;
        assert!(!accounting.try_borrow_elastic(MemoryPool::PageCache, huge));
    }

    #[test]
    fn serverless_profile_disables_elastic_borrowing() {
        let accounting = MemoryAccounting::new(budget(256 * MIB), DeployProfile::Serverless);
        assert!(!accounting.elastic_borrowing_enabled());
        for pool in MEMORY_POOLS {
            assert_eq!(
                accounting.elastic_ceiling_bytes(pool),
                accounting.share_bytes(pool)
            );
            assert!(!accounting.try_borrow_elastic(pool, 4096));
        }
    }

    #[test]
    fn large_node_caps_elastic_reserve_at_256_mib() {
        let accounting = MemoryAccounting::new(budget(4 * GIB), DeployProfile::Cluster);
        // 20% of 4 GiB is 819 MiB, capped to 256 MiB; policy reserve is 5% = 204.8 MiB.
        assert_eq!(accounting.elastic_reserve_bytes(), 256 * MIB);
    }

    #[test]
    fn governor_posture_expands_greedy_ceiling_and_pauses_under_yielding_pressure() {
        let accounting = MemoryAccounting::new(budget(1 * GIB), DeployProfile::Embedded);
        let balanced_ceiling = accounting.elastic_ceiling_bytes(MemoryPool::SegmentArena);

        // Greedy (15% reserve) unlocks extra borrowable capacity safely.
        accounting.apply_governor_posture(1_500, false);
        assert!(!accounting.elastic_borrowing_paused());
        let greedy_ceiling = accounting.elastic_ceiling_bytes(MemoryPool::SegmentArena);
        assert!(greedy_ceiling > balanced_ceiling);
        assert!(greedy_ceiling + accounting.elastic_reserve_bytes() <= 1 * GIB);

        // Yielding (30% reserve + paused) blocks new elastic borrowing immediately.
        accounting.apply_governor_posture(3_000, true);
        assert!(accounting.elastic_borrowing_paused());
        assert_eq!(
            accounting.elastic_ceiling_bytes(MemoryPool::SegmentArena),
            accounting.share_bytes(MemoryPool::SegmentArena)
        );
        assert!(!accounting.try_borrow_elastic(MemoryPool::SegmentArena, 4096));

        // Serverless stays non-borrowing even if Greedy posture is applied.
        let sl = MemoryAccounting::new(budget(256 * MIB), DeployProfile::Serverless);
        sl.apply_governor_posture(1_500, false);
        assert!(sl.elastic_borrowing_paused());
        assert!(!sl.try_borrow_elastic(MemoryPool::SegmentArena, 4096));
    }

    #[test]
    fn padded_atomics_are_128_byte_aligned() {
        assert_eq!(std::mem::align_of::<PaddedAtomicU64>(), 128);
        assert!(std::mem::size_of::<PaddedAtomicU64>() >= 128);
    }

    #[test]
    fn thread_ledger_slack_batches_small_deltas_and_flushes_at_1_mib_or_guard_drop() {
        let accounting = MemoryAccounting::new(budget(GIB), DeployProfile::Embedded);
        assert_eq!(
            accounting.effective_ledger_slack_bytes(),
            THREAD_LEDGER_SLACK_BYTES
        );
        assert_eq!(accounting.ledger_flushes_total(), 0);

        {
            let _guard = accounting.thread_ledger_guard();
            // Intra-request charge+release pairs cancel out completely in TLS with
            // zero shared atomic traffic.
            for _ in 0..2_000 {
                accounting.charge_batched(MemoryPool::QueryBuffers, 16 * 1024);
                accounting.release_batched(MemoryPool::QueryBuffers, 16 * 1024);
            }
            assert_eq!(accounting.ledger_flushes_total(), 0);
            assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);

            // Net accumulation below 1 MiB stays buffered locally.
            accounting.charge_batched(MemoryPool::SegmentArena, 512 * 1024);
            assert_eq!(accounting.ledger_flushes_total(), 0);
            assert_eq!(accounting.used_bytes(MemoryPool::SegmentArena), 0);
            assert_eq!(
                accounting.used_bytes_with_local_slack(MemoryPool::SegmentArena),
                512 * 1024
            );

            // Crossing 1 MiB flushes automatically in a single shared atomic op.
            accounting.charge_batched(MemoryPool::SegmentArena, 512 * 1024);
            assert_eq!(accounting.ledger_flushes_total(), 1);
            assert_eq!(accounting.used_bytes(MemoryPool::SegmentArena), MIB);

            // Remaining 128 KiB delta flushes automatically when `_guard` drops.
            accounting.charge_batched(MemoryPool::SegmentArena, 128 * 1024);
            assert_eq!(accounting.used_bytes(MemoryPool::SegmentArena), MIB);
        }

        assert_eq!(accounting.ledger_flushes_total(), 2);
        assert_eq!(
            accounting.used_bytes(MemoryPool::SegmentArena),
            MIB + 128 * 1024
        );
    }

    #[test]
    fn thread_ledger_slack_disabled_on_serverless_and_accurate_under_multithread_stress() {
        let sl = MemoryAccounting::new(budget(256 * MIB), DeployProfile::Serverless);
        assert_eq!(sl.effective_ledger_slack_bytes(), 0);
        sl.charge_batched(MemoryPool::QueryBuffers, 4096);
        assert_eq!(sl.used_bytes(MemoryPool::QueryBuffers), 4096);

        let accounting =
            std::sync::Arc::new(MemoryAccounting::new(budget(GIB), DeployProfile::Cluster));
        let mut handles = Vec::new();
        for _ in 0..16 {
            let acc = std::sync::Arc::clone(&accounting);
            handles.push(std::thread::spawn(move || {
                let _guard = acc.thread_ledger_guard();
                for _ in 0..1_000 {
                    acc.charge_batched(MemoryPool::SegmentArena, 4096);
                    acc.release_batched(MemoryPool::SegmentArena, 2048);
                }
            }));
        }
        for h in handles {
            h.join().expect("worker join");
        }
        // 16 threads × 1,000 × net +2,048 B = 32 MiB exact, with far fewer flushes than 32,000 ops!
        assert_eq!(
            accounting.used_bytes(MemoryPool::SegmentArena),
            16 * 1_000 * 2048
        );
        assert!(
            accounting.ledger_flushes_total() <= 64,
            "expected <= 64 shared flushes for 32,000 batched ops, got {}",
            accounting.ledger_flushes_total()
        );
    }

    #[test]
    fn big_ram_adaptive_policy_scales_page_cache_to_65_pct_while_preserving_sum_le_budget() {
        // Small Pi 4 (3 GiB) and Serverless (256 MiB) stay razor-lean.
        let pi = BudgetShares::resolve_adaptive(budget(3 * GIB), DeployProfile::Cluster);
        assert_eq!(pi.policy().basis_points(MemoryPool::PageCache), 2_000);
        assert!(pi.total_share_bytes() <= 3 * GIB);

        let sl = BudgetShares::resolve_adaptive(budget(256 * MIB), DeployProfile::Serverless);
        assert_eq!(sl.policy().basis_points(MemoryPool::PageCache), 250);
        assert!(sl.total_share_bytes() <= 256 * MIB);

        // 8 GiB mid-tier -> 45% PageCache, 10% QueryBuffers.
        let mid = BudgetShares::resolve_adaptive(budget(8 * GIB), DeployProfile::Cluster);
        assert_eq!(mid.policy().basis_points(MemoryPool::PageCache), 4_500);
        assert_eq!(mid.policy().basis_points(MemoryPool::QueryBuffers), 1_000);
        assert_eq!(mid.policy().total_basis_points(), 9_500);
        assert!(mid.total_share_bytes() <= 8 * GIB);

        // 32 GiB & 128 GiB monster tiers -> 65% PageCache, 15% QueryBuffers!
        for big in [32 * GIB, 128 * GIB] {
            let shares = BudgetShares::resolve_adaptive(budget(big), DeployProfile::Cluster);
            assert_eq!(shares.policy().basis_points(MemoryPool::PageCache), 6_500);
            assert_eq!(
                shares.policy().basis_points(MemoryPool::QueryBuffers),
                1_500
            );
            assert_eq!(shares.policy().total_basis_points(), 9_500);
            assert!(shares.total_share_bytes() <= big);
        }
    }

    /// New rows had 1.6 GiB just below 4 GiB and 0.8 from there on, 3.2 GiB just
    /// below 16 GiB and 1.3 from there on.
    #[test]
    fn more_memory_never_leaves_less_for_new_rows_pages_or_queries() {
        let pools = [
            MemoryPool::PageCache,
            MemoryPool::SegmentArena,
            MemoryPool::QueryBuffers,
        ];
        let resolve = |bytes, profile| BudgetShares::resolve_adaptive(budget(bytes), profile);
        for profile in PROFILES {
            let mut before = resolve(256 * MIB, profile);
            for mib in 257..=(130 * 1024) {
                let now = resolve(mib * MIB, profile);
                let policy = now.policy();
                assert_eq!(
                    now.total_share_bytes(),
                    now.budget_bytes() / 10_000 * u64::from(policy.total_basis_points())
                );
                for pool in pools {
                    let (before, now) = (before.share_bytes(pool), now.share_bytes(pool));
                    assert!(now >= before, "{pool:?} at {mib} MiB: {before}, then {now}");
                }
                before = now;
            }
        }
    }

    #[test]
    fn adaptive_transfers_preserve_the_reserve_at_byte_boundaries() {
        // First byte of each tier, last donor change and return to the
        // original arena fraction. Shares round down in 10,000-byte steps.
        for boundary in [
            4 * GIB,
            6_442_440_000,
            8_589_920_000,
            16 * GIB,
            22_408_520_000,
            32 * GIB,
            42_949_650_000,
            64 * GIB,
            u64::MAX - 1,
        ] {
            for profile in PROFILES {
                let resolve = |bytes| BudgetShares::resolve_adaptive(budget(bytes), profile);
                let mut previous = resolve(boundary - 1);
                for bytes in [boundary, boundary + 1] {
                    let now = resolve(bytes);
                    let raw = BudgetShares::resolve_with_policy(budget(bytes), now.policy());
                    assert_eq!(now.total_share_bytes(), raw.total_share_bytes());
                    assert!(now.total_share_bytes() <= (bytes / 10_000) * 9_500);
                    if profile == DeployProfile::Serverless {
                        assert_eq!(now, BudgetShares::resolve(budget(bytes), profile));
                    }
                    for pool in MEMORY_POOLS {
                        let share = now.share_bytes(pool);
                        match pool {
                            MemoryPool::SegmentArena
                            | MemoryPool::PageCache
                            | MemoryPool::QueryBuffers => {
                                assert!(share >= previous.share_bytes(pool), "{pool:?} at {bytes}");
                            }
                            _ => assert_eq!(share, raw.share_bytes(pool)),
                        }
                    }
                    previous = now;
                }
            }
        }
    }

    #[test]
    fn only_budgets_just_above_a_limit_move_memory_to_new_rows() {
        let shares = |mib: u64| {
            let shares = BudgetShares::resolve_adaptive(budget(mib * MIB), DeployProfile::Cluster);
            let policy = shares.policy();
            let moved = |pool| {
                let planned = mib * MIB / 10_000 * u64::from(policy.basis_points(pool));
                (shares.share_bytes(pool) as i64 - planned as i64) / MIB as i64
            };
            MEMORY_POOLS.map(moved)
        };
        // page_cache, blob_cache_l1, segment_arena, index_memory, wal_buffers,
        // query_buffers, in MiB.
        assert_eq!(shares(4 * 1024 - 1), [0; MEMORY_POOL_COUNT]);
        assert_eq!(shares(4 * 1024), [-614, 0, 819, 0, 0, -204]);
        assert_eq!(shares(6 * 1024), [0, 0, 409, 0, 0, -409]);
        assert_eq!(shares(8 * 1024), [0; MEMORY_POOL_COUNT]);
        assert_eq!(shares(16 * 1024), [-1146, 0, 1966, 0, 0, -819]);
        assert_eq!(shares(32 * 1024), [0, 0, 655, 0, 0, -655]);
        assert_eq!(shares(64 * 1024), [0; MEMORY_POOL_COUNT]);
    }

    proptest::proptest! {
        #[test]
        fn randomized_accounting_sequences_never_underflow_or_exceed_when_admitted(
            ops in proptest::collection::vec((0usize..MEMORY_POOL_COUNT, 0u8..3, 0u64..4096), 1..256)
        ) {
            let accounting = MemoryAccounting::new(budget(64 * MIB), DeployProfile::Embedded);
            let budget = accounting.budget().resolved_bytes;

            for (pool_idx, op, bytes) in ops {
                let pool = MEMORY_POOLS[pool_idx];
                match op {
                    0 => {
                        if accounting.total_used_bytes().saturating_add(bytes) <= budget {
                            accounting.charge(pool, bytes);
                        }
                    }
                    1 => accounting.release(pool, bytes),
                    _ => accounting.report(pool, accounting.used_bytes(pool).saturating_sub(bytes)),
                }

                prop_assert!(accounting.used_bytes(pool) <= budget);
                prop_assert!(accounting.total_used_bytes() <= budget);
            }
        }
    }

    #[test]
    fn elastic_accel_integrates_exact_once_with_authoritative_admission_ledger() {
        let acc = MemoryAccounting::new(budget(GIB), DeployProfile::Cluster);
        let reserve = acc.elastic_reserve_bytes();
        let usable = GIB - reserve;

        // Reserve 64 MiB for elastic acceleration.
        assert!(acc.try_reserve_elastic_accel(64 * MIB, 128 * MIB));
        assert_eq!(acc.elastic_accel_bytes(), 64 * MIB);
        assert_eq!(acc.total_used_bytes(), 64 * MIB);

        // Storage sample reconciliation NEVER erases owned elastic acceleration
        // or query buffer reservations.
        assert!(acc.try_charge_query_buffer(32 * MIB));
        acc.report(MemoryPool::SegmentArena, 128 * MIB);
        acc.reconcile_non_query_admission(128 * MIB);
        assert_eq!(acc.elastic_accel_bytes(), 64 * MIB);
        assert_eq!(acc.used_bytes(MemoryPool::QueryBuffers), 32 * MIB);
        assert_eq!(acc.total_used_bytes(), (128 + 32 + 64) * MIB);

        // Mutation growth + query buffer checks see elastic_accel_bytes ONCE:
        // trying to push total committed past `budget` is rejected.
        let remaining_to_budget = GIB - (128 + 32 + 64) * MIB;
        assert!(!acc.try_reserve_mutation_growth(remaining_to_budget + 1));
        assert!(!acc.try_charge_query_buffer(remaining_to_budget + 1));
        assert!(acc.try_reserve_mutation_growth(remaining_to_budget));
        // Now committed == GIB, so further elastic reservation must fail closed.
        assert!(!acc.try_reserve_elastic_accel(64 * 1024, 128 * MIB));

        // Reset sample to modest usage; elastic borrowing respects usable_global
        // (never consuming elastic_reserve_bytes) and sibling pool floors.
        acc.report(MemoryPool::SegmentArena, 0);
        acc.reconcile_non_query_admission(0);
        let huge = usable;
        assert!(!acc.try_reserve_elastic_accel(huge, GIB));
        assert!(!acc.try_borrow_elastic(MemoryPool::SegmentArena, huge));

        // Exact-once release restores zero balance cleanly.
        acc.release_elastic_accel(64 * MIB);
        acc.release_query_buffer(32 * MIB);
        assert_eq!(acc.elastic_accel_bytes(), 0);
        assert_eq!(acc.total_used_bytes(), 0);
        assert_eq!(acc.admission_committed_bytes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn lockfree_query_buffer_charge_never_blocks_on_non_query_mutex_and_stays_exact() {
        let acc = Arc::new(MemoryAccounting::new(
            budget(64 * MIB),
            DeployProfile::Cluster,
        ));
        // Zero-byte charge/release no-ops cleanly.
        assert!(acc.try_charge_query_buffer(0));
        acc.release_query_buffer(0);
        assert_eq!(acc.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(acc.admission_committed_bytes.load(Ordering::Acquire), 0);

        // Proof of lock-freedom: while `admission_non_query_bytes` is held by
        // this thread, another thread MUST complete `try_charge_query_buffer`
        // and `release_query_buffer` without ever blocking on the mutex.
        {
            let _held = acc.admission_non_query_bytes.lock();
            let acc_clone = Arc::clone(&acc);
            let handle = std::thread::spawn(move || {
                assert!(acc_clone.try_charge_query_buffer(16 * MIB));
                assert_eq!(acc_clone.used_bytes(MemoryPool::QueryBuffers), 16 * MIB);
                acc_clone.release_query_buffer(16 * MIB);
                assert_eq!(acc_clone.used_bytes(MemoryPool::QueryBuffers), 0);
            });
            handle
                .join()
                .expect("lock-free query buffer charge/release must not block on non-query mutex");
        }

        // High-concurrency linearizability stress across 16 threads:
        // 12 query-buffer reader threads + 2 mutation/reconcile threads + 2 elastic-accel threads
        // all racing against a tight 4 MiB budget.
        let tight = Arc::new(MemoryAccounting::new(
            budget(4 * MIB),
            DeployProfile::Cluster,
        ));
        let budget_bytes = tight.budget().resolved_bytes;
        let max_observed = Arc::new(AtomicU64::new(0));
        let mut handles = Vec::new();

        for _ in 0..12 {
            let a = Arc::clone(&tight);
            let peak = Arc::clone(&max_observed);
            handles.push(std::thread::spawn(move || {
                for i in 0..4_000u64 {
                    let req = ((i % 16) + 1) * 16 * 1024;
                    if a.try_charge_query_buffer(req) {
                        let cur = a.admission_committed_bytes.load(Ordering::Acquire);
                        peak.fetch_max(cur, Ordering::Relaxed);
                        a.release_query_buffer(req);
                    }
                }
            }));
        }
        for _ in 0..2 {
            let a = Arc::clone(&tight);
            let peak = Arc::clone(&max_observed);
            handles.push(std::thread::spawn(move || {
                for i in 0..1_000u64 {
                    let req = ((i % 8) + 1) * 64 * 1024;
                    if a.try_reserve_mutation_growth(req) {
                        let cur = a.admission_committed_bytes.load(Ordering::Acquire);
                        peak.fetch_max(cur, Ordering::Relaxed);
                        // Reconcile drops outstanding mutation growth cleanly.
                        a.reconcile_non_query_admission(0);
                    }
                }
            }));
        }
        for _ in 0..2 {
            let a = Arc::clone(&tight);
            let peak = Arc::clone(&max_observed);
            handles.push(std::thread::spawn(move || {
                for _ in 0..1_000u64 {
                    if a.try_reserve_elastic_accel(64 * 1024, 512 * 1024) {
                        let cur = a.admission_committed_bytes.load(Ordering::Acquire);
                        peak.fetch_max(cur, Ordering::Relaxed);
                        a.release_elastic_accel(64 * 1024);
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("stress worker");
        }
        tight.reconcile_non_query_admission(0);

        assert!(
            max_observed.load(Ordering::Acquire) <= budget_bytes,
            "committed ledger must never exceed budget ({} > {budget_bytes})",
            max_observed.load(Ordering::Acquire)
        );
        assert_eq!(tight.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(tight.elastic_accel_bytes(), 0);
        assert_eq!(tight.admission_committed_bytes.load(Ordering::Acquire), 0);
        assert_eq!(tight.total_used_bytes(), 0);
    }

    #[test]
    fn b380_buffers_moving_between_threads_are_not_double_releases() {
        let accounting = Arc::new(MemoryAccounting::new(
            budget(1024 * 1024 * 1024),
            DeployProfile::Cluster,
        ));
        let mut workers = Vec::new();
        for _ in 0..4 {
            // One thread charges every buffer, the other one releases it once.
            let (sender, receiver) = std::sync::mpsc::sync_channel::<u64>(0);
            let charging = Arc::clone(&accounting);
            workers.push(std::thread::spawn(move || {
                for _ in 0..200_000 {
                    assert!(charging.try_charge_query_buffer(64 * 1024));
                    if sender.send(64 * 1024).is_err() {
                        break;
                    }
                }
            }));
            let releasing = Arc::clone(&accounting);
            workers.push(std::thread::spawn(move || {
                for bytes in receiver {
                    releasing.release_query_buffer(bytes);
                }
            }));
        }
        while workers.iter().any(|worker| !worker.is_finished()) {
            accounting.used_bytes(MemoryPool::QueryBuffers);
        }
        for worker in workers {
            worker.join().expect("every buffer was released once");
        }
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(
            accounting
                .query_buffer_over_released_bytes
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            accounting.admission_committed_bytes.load(Ordering::Acquire),
            0
        );
    }

    #[test]
    fn b380_double_release_is_counted_and_does_not_stop_the_server() {
        let accounting = MemoryAccounting::new(budget(1024 * 1024 * 1024), DeployProfile::Cluster);
        let over_released = || {
            accounting
                .query_buffer_over_released_bytes
                .load(Ordering::Relaxed)
        };
        accounting.record_query_buffer_charge(4096);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 4096);
        accounting.record_query_buffer_release(4096);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(over_released(), 0);

        accounting.record_query_buffer_release(4096);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(over_released(), 4096);
    }

    #[test]
    fn b105_tls_query_buffer_lease_scales_and_bypasses_tight_budgets() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * MIB;

        // 1. Tight `<= 256 MiB` container budget and Serverless profile MUST strictly bypass TLS lease.
        for (cap, profile) in [
            (256 * MIB, DeployProfile::Cluster),
            (64 * MIB, DeployProfile::Embedded),
            (512 * MIB, DeployProfile::Serverless),
        ] {
            let acc = MemoryAccounting::new(budget(cap), profile);
            assert!(acc.try_charge_query_buffer(64 * 1024));
            assert_eq!(acc.used_bytes(MemoryPool::QueryBuffers), 64 * 1024);
            assert_eq!(acc.tls_query_buffer_leased_bytes(), 0);
            acc.release_query_buffer(64 * 1024);
            assert_eq!(acc.used_bytes(MemoryPool::QueryBuffers), 0);
            assert_eq!(acc.tls_query_buffer_leased_bytes(), 0);
            assert_eq!(acc.admission_committed_bytes.load(Ordering::Acquire), 0);
        }

        // 2. Large `1 GiB` server budget uses bounded TLS leases across 8 concurrent threads
        //    plus cross-thread charge/release transfer, and reclaims 100% on thread exit.
        let large = Arc::new(MemoryAccounting::new(budget(GIB), DeployProfile::Cluster));
        let bar = Arc::new(std::sync::Barrier::new(8));
        let mut workers = Vec::with_capacity(8);
        for _ in 0..8 {
            let a = Arc::clone(&large);
            let b = Arc::clone(&bar);
            workers.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..4_000 {
                    assert!(a.try_charge_query_buffer(64 * 1024));
                    a.release_query_buffer(64 * 1024);
                }
                assert!(
                    a.tls_query_buffer_leased_bytes() > 0,
                    "large server budget with ample headroom must hold bounded TLS lease"
                );
            }));
        }
        for w in workers {
            w.join().expect("b105 tls worker");
        }
        // Thread exit must automatically drain every worker's TLS lease back to 0.
        assert_eq!(large.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(large.tls_query_buffer_leased_bytes(), 0);
        assert_eq!(large.admission_committed_bytes.load(Ordering::Acquire), 0);

        // Cross-thread charge on Thread A + release on Thread B preserves exact conservation.
        let a_ref = Arc::clone(&large);
        let (tx, rx) = std::sync::mpsc::channel();
        let t_a = std::thread::spawn(move || {
            assert!(a_ref.try_charge_query_buffer(64 * 1024));
            tx.send(64 * 1024u64).unwrap();
        });
        let b_ref = Arc::clone(&large);
        let t_b = std::thread::spawn(move || {
            let bytes = rx.recv().unwrap();
            b_ref.release_query_buffer(bytes);
        });
        t_a.join().unwrap();
        t_b.join().unwrap();
        assert_eq!(large.used_bytes(MemoryPool::QueryBuffers), 0);
        assert_eq!(large.tls_query_buffer_leased_bytes(), 0);
        assert_eq!(large.admission_committed_bytes.load(Ordering::Acquire), 0);

        // 3. Free headroom `< 25%` or working_set_quarters < 4 immediately drains & bypasses TLS lease.
        assert!(large.try_charge_query_buffer(64 * 1024));
        large.release_query_buffer(64 * 1024);
        assert_eq!(
            large.tls_query_buffer_leased_bytes(),
            TLS_QUERY_BUFFER_LEASE_BYTES
        );

        large.reconcile_non_query_admission(800 * MIB); // < 25% free on 1 GiB
        assert!(large.try_charge_query_buffer(64 * 1024));
        large.release_query_buffer(64 * 1024);
        assert_eq!(
            large.tls_query_buffer_leased_bytes(),
            0,
            "low headroom (<25% free) must drain and bypass TLS query-buffer lease"
        );
        assert_eq!(
            large.admission_committed_bytes.load(Ordering::Acquire),
            800 * MIB
        );

        // Restore headroom, warm lease again, then trigger pressure via quarters < 4.
        large.reconcile_non_query_admission(0);
        assert!(large.try_charge_query_buffer(64 * 1024));
        large.release_query_buffer(64 * 1024);
        assert_eq!(
            large.tls_query_buffer_leased_bytes(),
            TLS_QUERY_BUFFER_LEASE_BYTES
        );

        large.set_working_set_quarters(3);
        assert!(large.try_charge_query_buffer(64 * 1024));
        large.release_query_buffer(64 * 1024);
        assert_eq!(
            large.tls_query_buffer_leased_bytes(),
            0,
            "working_set_quarters < 4 must drain and bypass TLS query-buffer lease"
        );
        assert_eq!(large.admission_committed_bytes.load(Ordering::Acquire), 0);
        large.flush_thread_ledger();
    }
}
