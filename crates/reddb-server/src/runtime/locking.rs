//! Intent-lock hierarchy adapter — `Resource` naming + `LockerGuard` RAII.
//!
//! Thin layer over `crate::runtime::lock_manager::LockManager`
//! that gives the runtime dispatch paths a typed API:
//!
//! - Read dispatch: `(Global, IS) → (Collection, IS)`
//! - Write dispatch: `(Global, IX) → (Collection, IX)`
//! - DDL dispatch: `(Global, IX) → (Catalog, X) → (Collection, X)`
//!
//! The adapter owns:
//!
//! 1. A `Resource` enum that maps the two hierarchy levels to the
//!    byte-key format `LockManager` expects (no string collisions,
//!    cheap encoding).
//! 2. A `LockerGuard` that records each `(resource, mode)` pair in
//!    acquisition order and releases them on drop. Releases run in
//!    reverse order so the global lock is the last to go.
//! 3. A tiny monotonic `TxnId` allocator keyed by the current
//!    connection id — enough for deadlock detection to distinguish
//!    concurrent acquirers.
//!
//! The adapter does **not** implement ordered-acquire enforcement
//! via phantom types yet (TODO for P1.T4); callers currently discipline
//! themselves by always going `Global → Collection`.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::runtime::lock_manager::{
    FastIntentGuard, LockManager, LockMode, LockResult, TableFences, TxnId,
};

/// Hierarchical resources the runtime locks on. The byte-key encoding
/// prefixes each level with a discriminator so `Collection("global")`
/// can never collide with the true global-scope `Resource::Global`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Resource {
    Global,
    /// Shared catalog state every DDL rewrites (system collections,
    /// physical metadata, full-store persist). DDL holds it exclusively
    /// between `Global` and `Collection`, which serialises DDL (#2376).
    Catalog,
    Collection(String),
    /// Held shared while a `DROP COLUMN` removes values, a batch at a time.
    /// Every other statement then takes its locks one by one. Without it each
    /// batch would wait for all statements that run on the server.
    DroppedValues,
}

impl Resource {
    /// Deterministic byte-key for the underlying `LockManager`.
    pub fn key(&self) -> Vec<u8> {
        match self {
            Resource::Global => b"G/".to_vec(),
            Resource::Catalog => b"K/".to_vec(),
            Resource::Collection(name) => {
                let mut out = Vec::with_capacity(2 + name.len());
                out.extend_from_slice(b"C/");
                out.extend_from_slice(name.as_bytes());
                out
            }
            Resource::DroppedValues => b"D/".to_vec(),
        }
    }
}

/// Outcome of a `try_acquire` — `Granted` / `Upgraded` fall through to
/// the guard, the rest bubble up as an error the caller can log or
/// retry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcquireError {
    Deadlock(Vec<TxnId>),
    Timeout,
    LockLimitExceeded,
    /// Requested mode isn't compatible with a mode this guard already
    /// holds on the same resource and can't be upgraded there.
    IncompatibleEscalation {
        resource: Resource,
        held: LockMode,
        requested: LockMode,
    },
}

impl std::fmt::Display for AcquireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Deadlock(cycle) => write!(f, "deadlock detected (cycle: {cycle:?})"),
            Self::Timeout => f.write_str("lock acquire timed out"),
            Self::LockLimitExceeded => f.write_str("per-txn lock limit exceeded"),
            Self::IncompatibleEscalation {
                resource,
                held,
                requested,
            } => write!(
                f,
                "cannot escalate lock on {resource:?}: held={held:?} requested={requested:?}"
            ),
        }
    }
}

impl std::error::Error for AcquireError {}

/// Monotonic per-process TxnId allocator. Deadlock detection needs
/// acquirer uniqueness, not connection identity, so a plain counter
/// suffices. `0` is reserved by the underlying lock manager for "not
/// a real txn", so allocation starts at `1`.
static NEXT_TXN_ID: AtomicU64 = AtomicU64::new(1);

pub fn fresh_txn_id() -> TxnId {
    NEXT_TXN_ID.fetch_add(1, Ordering::Relaxed)
}

/// Acquisition record tracked by the guard so drop can release in
/// reverse order.
#[derive(Debug, Clone)]
struct Held {
    resource: Resource,
    mode: LockMode,
}

thread_local! {
    /// Guards on this thread that hold locks from the lock table.
    static HOLDING_GUARDS: Cell<usize> = const { Cell::new(0) };
}

/// RAII guard over a set of acquired locks. Drop releases every
/// acquired resource in reverse-acquire order, so the common
/// `Global → Collection` path releases `Collection` first then
/// `Global`.
pub struct LockerGuard {
    manager: Arc<LockManager>,
    txn_id: TxnId,
    held: Vec<Held>,
    passes_queue: bool,
    /// The only tables a definition changes, if that is known.
    tables: Option<TableFences>,
    fast_intent: Option<FastIntentGuard>,
}

impl LockerGuard {
    /// Start a new guard bound to the given manager. No locks are
    /// acquired yet — callers chain `acquire` calls.
    ///
    /// A statement that runs inside another one doesn't queue behind waiting
    /// DDL: that DDL can be waiting for the outer statement.
    pub fn new(manager: Arc<LockManager>) -> Self {
        let nested =
            LockManager::thread_holds_fast_intent() || HOLDING_GUARDS.with(|n| n.get() > 0);
        Self {
            manager,
            txn_id: fresh_txn_id(),
            held: Vec::with_capacity(2),
            passes_queue: nested,
            tables: None,
            fast_intent: None,
        }
    }

    /// Don't queue behind waiting DDL. For a caller that already holds something
    /// other statements wait for, such as reserved rows.
    pub(crate) fn pass_queue(&mut self) {
        self.passes_queue = true;
    }

    /// For a definition that changes nothing but `tables`: don't wait for
    /// statements that touch only other tables.
    pub(crate) fn only_changes(&mut self, tables: TableFences) {
        self.tables = Some(tables);
    }

    /// Zero-allocation fast path for mutually-compatible statement intent locks
    /// (`IS`/`IX`) when no DDL / Exclusive / Shared lock is active.
    pub fn try_fast_intent(manager: Arc<LockManager>, count: u64) -> Option<Self> {
        let fast = manager.try_acquire_fast_intent(count)?;
        Some(Self::fast(manager, fast))
    }

    /// The same for a statement that touches nothing but `tables`.
    pub(crate) fn try_fast_intent_on(
        manager: Arc<LockManager>,
        count: u64,
        tables: TableFences,
    ) -> Option<Self> {
        let fast = manager.try_acquire_fast_intent_on(count, tables)?;
        Some(Self::fast(manager, fast))
    }

    fn fast(manager: Arc<LockManager>, fast: FastIntentGuard) -> Self {
        Self {
            manager,
            txn_id: 0,
            held: Vec::new(),
            passes_queue: false,
            tables: None,
            fast_intent: Some(fast),
        }
    }

    /// Acquire a lock on `resource` with `mode`. Records the
    /// acquisition so drop can reverse it. Rejects illegal upgrades
    /// (already holding Exclusive, requesting Shared) with
    /// `IncompatibleEscalation` so bugs in the dispatch layer don't
    /// silently downgrade.
    pub fn acquire(&mut self, resource: Resource, mode: LockMode) -> Result<(), AcquireError> {
        let timeout = self.manager.config().default_timeout;
        self.acquire_within(resource, mode, timeout)
    }

    /// `acquire` that gives up after `timeout`.
    pub(crate) fn acquire_within(
        &mut self,
        resource: Resource,
        mode: LockMode,
        timeout: Duration,
    ) -> Result<(), AcquireError> {
        // If we already hold this resource, only allow legal upgrades.
        if let Some(existing) = self.held.iter().find(|h| h.resource == resource) {
            let already = existing.mode;
            if already == mode {
                return Ok(());
            }
            if !already.can_upgrade_to(&mode) {
                return Err(AcquireError::IncompatibleEscalation {
                    resource,
                    held: already,
                    requested: mode,
                });
            }
        }

        let key = resource.key();
        let result = if self.passes_queue {
            self.manager
                .acquire_passing_queue(self.txn_id, &key, mode, timeout)
        } else {
            self.manager
                .acquire_on(self.txn_id, &key, mode, self.tables, timeout)
        };
        match result {
            LockResult::Granted | LockResult::Upgraded | LockResult::Waiting => {
                // `Waiting` shouldn't surface under the blocking
                // `acquire()` — treat it defensively as granted.
                self.record(resource, mode);
                Ok(())
            }
            LockResult::Deadlock(cycle) => Err(AcquireError::Deadlock(cycle)),
            LockResult::Timeout => Err(AcquireError::Timeout),
            LockResult::LockLimitExceeded => Err(AcquireError::LockLimitExceeded),
            // `AlreadyHeld` only fires when our own txn already had
            // the lock — equivalent to a no-op acquire from the
            // caller's POV. `TxnNotFound` shouldn't reach this layer
            // (release-before-acquire bug); treat both as success.
            LockResult::AlreadyHeld | LockResult::TxnNotFound => {
                self.record(resource, mode);
                Ok(())
            }
        }
    }

    fn record(&mut self, resource: Resource, mode: LockMode) {
        if self.held.is_empty() {
            HOLDING_GUARDS.with(|n| n.set(n.get() + 1));
        }
        self.held.push(Held { resource, mode });
    }

    /// Number of currently-held resources. Useful for lock-stats
    /// assertions in tests.
    pub fn held_count(&self) -> usize {
        self.held.len()
    }

    /// The txn id this guard uses for underlying `LockManager`
    /// acquisitions. Exposed for lock-stats inspection in tests.
    pub fn txn_id(&self) -> TxnId {
        self.txn_id
    }
}

impl Drop for LockerGuard {
    fn drop(&mut self) {
        if self.fast_intent.take().is_some() {
            return;
        }
        if !self.held.is_empty() {
            HOLDING_GUARDS.with(|n| n.set(n.get().saturating_sub(1)));
        }
        // Release in reverse acquire order. The per-resource release
        // is already robust against the lock not existing (manager
        // returns false), so we can just drain.
        while let Some(Held { resource, .. }) = self.held.pop() {
            let key = resource.key();
            self.manager.release(self.txn_id, &key);
        }
        // Belt-and-suspenders — clear any residue so deadlock
        // detection's wait-graph doesn't leak this txn.
        self.manager.release_all(self.txn_id);
    }
}

// Unit-level tests live in `tests/unit_locking.rs` because the
// project's lib-test target has pre-existing unrelated compile
// errors that would block `cargo test --lib`.
