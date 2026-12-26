//! Live optimistic MVCC snapshot, outcome and SSI tracking.
//!
//! This in-process state allocates transaction IDs, captures transaction and
//! statement snapshots, retains vacuum horizons, tracks aborted writers and
//! detects dangerous serializable read/write structures. The host runtime owns
//! write conflict validation, WAL publication and recovery of transaction outcomes.
//! Moving this state into the shared engine does not itself provide durability.

mod committed_keys;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::IsolationLevel;
use crate::storage::entity_id::EntityId;

/// Default autocommit-xid pool batch size. Each refill reserves this
/// many xids in a single `fetch_add` so back-to-back autocommit inserts
/// share one atomic op instead of paying it per row. Sized small to
/// keep a pristine `peek_next_xid()` close to the truth — VACUUM and
/// diagnostics observe the allocator high-water mark. Snapshots exclude
/// reserved-but-unused slots from visibility until a later snapshot.
pub(crate) const AUTOCOMMIT_POOL_BATCH: u64 = 16;

/// A transaction identifier. Monotonic across the lifetime of the process.
pub type Xid = u64;

/// Reserved xid meaning "not inside a transaction" — pre-MVCC rows stamp
/// this value so they stay visible to every snapshot.
pub const XID_NONE: Xid = 0;

/// Immutable snapshot taken at transaction start or statement start.
///
/// Callers evaluate `UnifiedEntity::is_visible(snapshot.xid)` on every
/// row returned from storage to filter out rows created by concurrent
/// transactions that hadn't committed when the snapshot was taken.
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// The snapshot's xid — every row with `xmin <= xid` created before
    /// the snapshot is visible (assuming `xmax` hasn't passed).
    pub xid: Xid,
    /// Active transactions and reserved-but-unissued pool xids at capture.
    /// Their writes must be *hidden* even when `xmin <= xid`, because
    /// the writer hadn't committed yet from this snapshot's point of view.
    pub in_progress: HashSet<Xid>,
}

impl Snapshot {
    /// Is a row with this xmin/xmax visible under this snapshot?
    ///
    /// Delegates to [`super::visibility::is_visible`] — the deep
    /// module that owns the full MVCC visibility predicate. The
    /// `aborted` argument is empty here because `Snapshot` does not
    /// carry the manager-level aborted set; callers that need the
    /// rolled-back-writer rule should consult [`SnapshotManager`]
    /// directly, or evolve `Snapshot` to embed an aborted view.
    pub fn sees(&self, xmin: Xid, xmax: Xid) -> bool {
        super::visibility::is_visible(xmin, xmax, self.xid, &self.in_progress, &HashSet::new())
    }
}

/// Per-transaction state tracked on the runtime while BEGIN/COMMIT/ROLLBACK
/// is active. Attached to a connection by the runtime Transaction State module.
#[derive(Debug, Clone)]
pub struct TxnContext {
    pub xid: Xid,
    pub started_unix_ms: i64,
    pub isolation: IsolationLevel,
    pub read_only: bool,
    /// Snapshot captured at BEGIN (SnapshotIsolation / Serializable) or
    /// refreshed per-statement (ReadCommitted).
    pub snapshot: Snapshot,
    /// Ordered list of `(savepoint_name, sub_xid)` entries (Phase
    /// 2.3.2e savepoints). Each SAVEPOINT pushes a freshly-allocated
    /// xid onto this stack; writes stamp xmin/xmax with the top entry
    /// so ROLLBACK TO SAVEPOINT can mark only those writes as aborted.
    /// RELEASE SAVEPOINT pops the named level plus everything above it
    /// without aborting — the sub-xids keep their effects and commit
    /// together with the parent. Empty stack means "writes use `xid`
    /// directly", matching pre-savepoint behaviour.
    pub savepoints: Vec<(String, Xid)>,
    /// Sub-xids popped by `RELEASE SAVEPOINT` that should still commit
    /// alongside the parent. PG semantics: released subtxns keep their
    /// writes — they're promoted to parent-visible at COMMIT. Stored
    /// separately from `savepoints` so their names are gone (cannot be
    /// rolled back or released again) while their xids remain trackable.
    pub released_sub_xids: Vec<Xid>,
}

impl TxnContext {
    /// Xid new writes in this connection should stamp onto tuples — the
    /// innermost open savepoint, or the parent xid when no savepoint is
    /// active.
    pub fn writer_xid(&self) -> Xid {
        self.savepoints.last().map(|(_, x)| *x).unwrap_or(self.xid)
    }
}

/// Central allocator and liveness tracker.
///
/// Uses an atomic counter for xid allocation and a parking_lot-guarded
/// HashSet for in-progress/aborted bookkeeping. The sets stay small —
/// only unfinished transactions plus a finite rollback history — so a
/// plain HashSet outperforms more complex data structures here.
///
/// # Autocommit xid pool
///
/// Single-row autocommit writes (`MutationEngine::append_one`) need an
/// xid that's "born committed" — they call `begin()` then `commit()`
/// back-to-back before the row is even durable. The pre-commit pool
/// (`autocommit_pool_*`) batches the reservation: one
/// `next_xid.fetch_add(BATCH)` reserves a contiguous range of xids,
/// each handed out via a single atomic without touching the
/// `RwLock<ManagerState>`. Pool xids are never inserted into `active`
/// or `aborted` so they look like already-committed transactions to
/// every snapshot — identical visibility semantics to the legacy
/// `begin()/commit()` pair (which also leaves the xid in neither set).
/// 128-byte cache-line-pair padded wrapper (`#[repr(align(128))]`) preventing
/// cross-core L1/L2 MESI false sharing (including x86 adjacent-line prefetchers
/// and ARM64 128B L2 lines) between write-hot transaction allocators and
/// read-hot MVCC snapshot state.
#[repr(align(128))]
struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub struct SnapshotManager {
    next_xid: CachePadded<AtomicU64>,
    /// Reservation window for the autocommit pool. Isolated onto its own
    /// 64-byte cache line so single-row autocommit writers never invalidate
    /// the L1/L2 lines holding `state` or `last_real_xid` for concurrent readers.
    autocommit_pool: CachePadded<parking_lot::Mutex<AutocommitPool>>,
    /// Bumped on every commit/rollback; isolated from reader-only MVCC metadata.
    visibility_revision: CachePadded<AtomicU64>,
    /// Reader-hot MVCC active/aborted snapshot state.
    state: CachePadded<parking_lot::RwLock<ManagerState>>,
    /// Active xids with all their changes in the log already, see
    /// [`note_logged`](Self::note_logged). Taken after `state`.
    logged: parking_lot::Mutex<HashSet<Xid>>,
    /// Active xids whose changes are being undone, see
    /// [`note_undoing`](Self::note_undoing).
    undoing: parking_lot::Mutex<HashSet<Xid>>,
    /// Newest xid handed out by `begin`, never one from the autocommit pool.
    last_real_xid: AtomicU64,
    /// Newest of those that did not name the one collection it changes.
    last_unscoped_xid: AtomicU64,
    /// A replayed change used a pool xid: from then on the pool no longer
    /// serves inserts alone and every hidden xid counts as a writer.
    replays_changes: std::sync::atomic::AtomicBool,
    /// Count of threads currently parked in `await_real_writers_of`.
    /// Keeps `commit()`/`rollback()` completely wait-free when nobody waits.
    active_waiters: CachePadded<std::sync::atomic::AtomicUsize>,
    /// Lock-free count of currently active (`begin`..`commit`/`rollback`) xids.
    active_count: CachePadded<AtomicU64>,
    /// Lock-free count of currently recorded aborted xids.
    aborted_count: CachePadded<AtomicU64>,
    /// Minimum currently active xid (`u64::MAX` when no writer is active).
    /// Maintained under `state.write()` with `SeqCst` paired with `aborted_count`
    /// so `try_autocommit_point_visible` resolves committed rows with zero locks.
    min_active_xid: CachePadded<AtomicU64>,
    /// Bumped on every autocommit pool issuance (`allocate_committed_xid`).
    /// Paired with `visibility_revision` + `active_count` for lock-free
    /// speculative read-snapshot reuse with a `Relaxed` pre-check.
    autocommit_issued: CachePadded<AtomicU64>,
    /// Speculative cached idle `ReadSnapshot` reused across concurrent readers
    /// between commits. Writers NEVER touch this field (zero MESI bounce under
    /// write-heavy stress); readers validate `(visibility_revision, autocommit_issued)`
    /// after a `Relaxed` `active_count == 0` pre-check.
    cached_read_snapshot: CachePadded<parking_lot::RwLock<Option<(u64, u64, Arc<Snapshot>)>>>,
    /// The row versions that listed writers closed, by collection. A list is
    /// made with the first such change and never taken away again. No thread
    /// holds `state` when it takes one of these locks.
    closed: parking_lot::RwLock<HashMap<Arc<str>, Arc<parking_lot::RwLock<ClosedRows>>>>,
    /// Who committed a key last. No thread holds `state` when it takes this lock.
    committed_keys: parking_lot::Mutex<committed_keys::CommittedKeys>,
    /// First number that no row had when this database was opened.
    opened_at: AtomicU64,
    /// Changed under `state.write()`.
    serializable_bytes: AtomicU64,
    /// Condition variable notified on writer commit/rollback so waiters wake
    /// in microseconds instead of sleeping on the OS timer quantum.
    active_wait_mu: parking_lot::Mutex<u64>,
    active_wait_cv: parking_lot::Condvar,
}

pub type LogicalRowKey = (String, EntityId);
/// Collection, tenant and key of a secret.
type VaultKey = (String, Option<String>, String);

/// About what an entry of a set takes: its place, as much again for the free
/// places of the table, and its text.
fn entry_bytes<T>(texts: [&str; 3]) -> u64 {
    let text: usize = texts.iter().map(|text| text.len()).sum();
    (2 * std::mem::size_of::<T>() + text) as u64
}

#[derive(Default)]
struct SerializableTxnState {
    read_set: HashSet<LogicalRowKey>,
    vault_reads: HashSet<(String, Option<String>, Option<String>)>,
    /// What it changed, known from its COMMIT on. A transaction that reads the
    /// older version only after that COMMIT finds the change here.
    write_set: HashSet<LogicalRowKey>,
    vault_writes: HashSet<VaultKey>,
    incoming_rw: HashSet<Xid>,
    outgoing_rw: HashSet<Xid>,
    /// What its sets take, in [`SnapshotManager::serializable_bytes`] too.
    bytes: u64,
    /// [`ManagerState::serializable_commits`] when it began.
    began_at: u64,
    /// The same at its COMMIT, with itself counted.
    committed_at: Option<u64>,
}

impl SerializableTxnState {
    fn read_secret_of(&self, written: &HashSet<VaultKey>) -> bool {
        self.vault_reads.iter().any(|(collection, tenant, key)| {
            written
                .iter()
                .any(|(written_collection, written_tenant, written_key)| {
                    collection == written_collection
                        && tenant == written_tenant
                        && key.as_ref().is_none_or(|key| key == written_key)
                })
        })
    }

    /// `other` had committed before this one began. It sees those changes, so
    /// nothing it does conflicts with them.
    fn began_after(&self, other: &Self) -> bool {
        other.committed_at.is_some_and(|at| at <= self.began_at)
    }

    fn read_a_change_of(&self, writer: &Self) -> bool {
        !self.read_set.is_disjoint(&writer.write_set) || self.read_secret_of(&writer.vault_writes)
    }
}

#[derive(Default)]
struct AutocommitPool {
    next: Xid,
    end: Xid,
    /// First xid of each recent reservation, oldest first. Lets a snapshot
    /// tell the insert slots in its `in_progress` from real writers. A batch
    /// that fell off the end is forgotten, and its xids then count as real
    /// writers: the answer only errs towards caution.
    batches: std::collections::VecDeque<Xid>,
}

/// Reservations remembered by [`AutocommitPool::batches`].
const AUTOCOMMIT_POOL_BATCH_HISTORY: usize = 4096;

impl AutocommitPool {
    fn reserved(&self, xid: Xid) -> bool {
        let after = self.batches.partition_point(|start| *start <= xid);
        after
            .checked_sub(1)
            .and_then(|index| self.batches.get(index))
            .is_some_and(|start| xid - start < AUTOCOMMIT_POOL_BATCH)
    }
}

#[derive(Default)]
struct ManagerState {
    /// An xmax can name only one writer. Each competing writer still hides
    /// the physical predecessor from its own reads until its xid finishes.
    contested_predecessors: HashMap<Xid, HashSet<(EntityId, Option<u64>)>>,
    /// xids that have started but not yet committed/rolled back. Ordered: the
    /// oldest one is needed at every begin and end, and one UPDATE can hold as
    /// many xids as it changes rows.
    active: BTreeSet<Xid>,
    /// Active autocommit updates whose publication is fenced by the durable
    /// result-cache epoch. They remain active for MVCC and vacuum.
    cache_coherent_updates: HashSet<Xid>,
    /// Oldest version required by each active transaction's captured snapshot.
    /// A newer reader can exclude an older writer even after that writer commits.
    snapshot_horizons: HashMap<Xid, Xid>,
    /// Captured statement frames also need history without an active SQL
    /// transaction. Counts let nested frames retain the same horizon safely.
    statement_horizons: HashMap<Xid, usize>,
    /// xids that rolled back. `is_visible` MUST treat these as invisible
    /// (the writer never committed). The set is pruned lazily by VACUUM.
    aborted: HashSet<Xid>,
    /// A low-level rollback of a non-active xid may invalidate already stored
    /// rows without a new row mutation. Checkpoint caches must validate fully.
    untracked_visibility_revision: u64,
    /// xids that must NOT be reclaimed by VACUUM because some higher-level
    /// object (a VCS commit, a long-lived replica snapshot) still points
    /// at them. Reference-counted so multiple pins coexist; decrementing
    /// to zero removes the entry. `prune_aborted` skips any xid present
    /// here so its row versions stay readable.
    pinned: HashMap<Xid, u32>,
    serializable: HashMap<Xid, SerializableTxnState>,
    /// Serializable transactions that have committed so far.
    serializable_commits: u64,
    /// The collections that a finished transaction or an autocommit writer
    /// changes, for writers that named them. One that is not here may change
    /// any collection; a bounded history only ever forgets towards that answer.
    scopes: std::collections::BTreeMap<Xid, WriterScope>,
    /// Open transactions, and savepoints inside of them, that have named every
    /// collection they changed so far. Kept apart from `scopes`, so that one
    /// that stays open for long is not forgotten.
    transactions: HashMap<Xid, OpenTransaction>,
    /// The number at which a writer that named its collections began to change
    /// this one, newest first.
    last_scoped: HashMap<Arc<str>, Xid>,
    /// The same for the newest writer that does not list the versions it closes.
    last_unlisted: HashMap<Arc<str>, Xid>,
}

enum WriterScope {
    One { collection: Arc<str>, listed: bool },
    Many(HashMap<Arc<str>, FirstChange>),
}

impl WriterScope {
    fn contains(&self, collection: &str) -> bool {
        match self {
            Self::One {
                collection: name, ..
            } => &**name == collection,
            Self::Many(changed) => changed.contains_key(collection),
        }
    }
}

struct OpenTransaction {
    since: std::time::Instant,
    changed: HashMap<Arc<str>, FirstChange>,
}

/// The place of a transaction's first change of a collection among all the
/// writers of that collection.
struct FirstChange {
    /// Its number in [`ManagerState::last_scoped`].
    began: Xid,
    /// The number that stood there before.
    previous: Xid,
    /// Whether every version it closed there so far is in [`ClosedRows`].
    listed: bool,
}

/// The versions of one collection's rows that listed writers closed, oldest
/// first. A reader whose snapshot does not see such a writer still needs the
/// old version, which can be gone from the indexes.
///
/// Nothing leaves the list in silence: `dropped` tells which readers have to
/// read the whole collection.
#[derive(Default)]
struct ClosedRows {
    entries: std::collections::VecDeque<ClosedRow>,
    /// The number of the newest entry that is no longer here.
    dropped: Xid,
}

/// A version of a row that a writer closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedVersion {
    pub id: EntityId,
    /// The row it is a version of. `None` if the writer has not read it.
    pub row: Option<EntityId>,
}

struct ClosedRow {
    /// The next transaction number when the entry was made. It is greater than
    /// the number of the writer and never falls from one entry to the next.
    number: Xid,
    writer: Xid,
    version: ClosedVersion,
}

/// Up to this length a list only grows.
const CLOSED_ROWS_FREE: usize = 256;

/// The longest list of closed versions, about 330 KB.
pub const CLOSED_ROWS_MAX: usize = 8192;

impl ClosedRows {
    fn drop_oldest(&mut self, count: usize) {
        if let Some(newest) = self.entries.drain(..count).next_back() {
            self.dropped = newest.number;
        }
    }

    /// Makes room for `more` entries, first by dropping those that no snapshot
    /// in use needs. `oldest_needed` is slow and is asked at most once for
    /// every 64 entries.
    fn make_room(&mut self, more: usize, oldest_needed: impl Fn() -> Xid) {
        let wanted = self.entries.len() + more;
        if wanted <= CLOSED_ROWS_FREE.max(self.entries.capacity()) && wanted <= CLOSED_ROWS_MAX {
            return;
        }
        let oldest_needed = oldest_needed();
        let unneeded = self
            .entries
            .partition_point(|entry| entry.number < oldest_needed);
        self.drop_oldest(unneeded);
        let wanted = self.entries.len() + more;
        if wanted > CLOSED_ROWS_MAX {
            let count = (wanted - CLOSED_ROWS_MAX).max(CLOSED_ROWS_MAX / 8);
            self.drop_oldest(count.min(self.entries.len()));
        } else if wanted > self.entries.capacity() / 4 * 3 {
            let capacity = (self.entries.capacity() * 2).clamp(wanted, CLOSED_ROWS_MAX);
            self.entries.reserve_exact(capacity - self.entries.len());
        }
    }
}

impl ManagerState {
    /// Whether the writer `xid` can have changed `collection`.
    fn may_change(&self, xid: Xid, collection: &str) -> bool {
        match self.transactions.get(&xid) {
            Some(transaction) => transaction.changed.contains_key(collection),
            None => self
                .scopes
                .get(&xid)
                .is_none_or(|scope| scope.contains(collection)),
        }
    }

    /// Whether the writer `xid` can have closed versions in `collection` that
    /// are in no list (`Break`), and if not, the number at which it began to
    /// change the collection, if it did.
    fn listed_since(&self, xid: Xid, collection: &str) -> ControlFlow<(), Option<Xid>> {
        let first = match (self.transactions.get(&xid), self.scopes.get(&xid)) {
            (Some(transaction), _) => transaction.changed.get(collection),
            (None, Some(WriterScope::Many(changed))) => changed.get(collection),
            (
                None,
                Some(WriterScope::One {
                    collection: name,
                    listed,
                }),
            ) => {
                return match (&**name == collection, listed) {
                    (false, _) => ControlFlow::Continue(None),
                    (true, true) => ControlFlow::Continue(Some(xid)),
                    (true, false) => ControlFlow::Break(()),
                };
            }
            (None, None) => return ControlFlow::Break(()),
        };
        match first {
            None => ControlFlow::Continue(None),
            Some(first) if first.listed => ControlFlow::Continue(Some(first.began)),
            Some(_) => ControlFlow::Break(()),
        }
    }

    fn note_unlisted(&mut self, collection: &Arc<str>, number: Xid) {
        let newest = self
            .last_unlisted
            .entry(Arc::clone(collection))
            .or_default();
        *newest = number.max(*newest);
    }

    /// Whether the writer `xid` can have changed anything.
    fn may_have_changed(&self, xid: Xid) -> bool {
        match (self.transactions.get(&xid), self.scopes.get(&xid)) {
            (Some(transaction), _) => !transaction.changed.is_empty(),
            (None, Some(WriterScope::Many(names))) => !names.is_empty(),
            _ => true,
        }
    }

    fn scoped_name(&self, collection: &str) -> Arc<str> {
        match self.last_scoped.get_key_value(collection) {
            Some((known, _)) => Arc::clone(known),
            None => Arc::from(collection),
        }
    }

    fn remember_scope(&mut self, xid: Xid, scope: WriterScope) {
        if self.scopes.len() == SCOPED_WRITER_HISTORY {
            self.scopes.pop_first();
        }
        self.scopes.insert(xid, scope);
    }

    /// A snapshot can hide a transaction after its end.
    fn finish_transaction(&mut self, xid: Xid) {
        if let Some(transaction) = self.transactions.remove(&xid) {
            self.remember_scope(xid, WriterScope::Many(transaction.changed));
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Called each time this thread has made something visible.
    pub(super) static AFTER_COMMIT: std::cell::RefCell<Option<Box<dyn Fn(&SnapshotManager)>>> =
        const { std::cell::RefCell::new(None) };
}

/// A transaction that has been open for longer will not end soon: nobody
/// waits for it.
const SHORT_TRANSACTION_MAX: std::time::Duration = std::time::Duration::from_millis(150);

/// Scoped writers remembered by [`ManagerState::scopes`].
const SCOPED_WRITER_HISTORY: usize = 8192;

/// Releases a statement's history requirement on every frame exit path.
pub struct SnapshotRetentionGuard {
    manager: Arc<SnapshotManager>,
    horizon: Xid,
}

impl Drop for SnapshotRetentionGuard {
    fn drop(&mut self) {
        let mut state = self.manager.state.write();
        let count = state
            .statement_horizons
            .get_mut(&self.horizon)
            .expect("a live snapshot retention guard has a registered horizon");
        if *count == 1 {
            state.statement_horizons.remove(&self.horizon);
        } else {
            *count -= 1;
        }
    }
}

impl SnapshotManager {
    pub fn new() -> Self {
        Self {
            // Start at 1 so xid=0 keeps its pre-MVCC "everyone sees it" meaning.
            next_xid: CachePadded::new(AtomicU64::new(1)),
            // Pool starts empty — first caller triggers a refill.
            autocommit_pool: CachePadded::new(parking_lot::Mutex::new(AutocommitPool::default())),
            visibility_revision: CachePadded::new(AtomicU64::new(0)),
            state: CachePadded::new(parking_lot::RwLock::new(ManagerState::default())),
            logged: parking_lot::Mutex::new(HashSet::new()),
            undoing: parking_lot::Mutex::new(HashSet::new()),
            last_real_xid: AtomicU64::new(0),
            last_unscoped_xid: AtomicU64::new(0),
            replays_changes: std::sync::atomic::AtomicBool::new(false),
            active_waiters: CachePadded::new(std::sync::atomic::AtomicUsize::new(0)),
            active_count: CachePadded::new(AtomicU64::new(0)),
            aborted_count: CachePadded::new(AtomicU64::new(0)),
            min_active_xid: CachePadded::new(AtomicU64::new(u64::MAX)),
            autocommit_issued: CachePadded::new(AtomicU64::new(0)),
            cached_read_snapshot: CachePadded::new(parking_lot::RwLock::new(None)),
            closed: parking_lot::RwLock::new(HashMap::new()),
            committed_keys: Default::default(),
            opened_at: AtomicU64::new(u64::MAX),
            serializable_bytes: AtomicU64::new(0),
            active_wait_mu: parking_lot::Mutex::new(0),
            active_wait_cv: parking_lot::Condvar::new(),
        }
    }

    /// Publish lock-free visibility bounds while holding `self.state.write()`.
    ///
    /// Ordering contract (paired with `try_autocommit_point_visible`):
    /// `aborted_count` is published with `SeqCst` BEFORE `min_active_xid`
    /// advances on `rollback`, while lock-free readers load `min_active_xid`
    /// BEFORE `aborted_count` (`SeqCst`). Thus a reader can never observe an
    /// advanced `min_active_xid` without also seeing `aborted_count > 0`.
    #[inline]
    fn sync_fast_visibility_atomics(&self, state: &ManagerState) {
        let min_active = state.active.first().copied().unwrap_or(u64::MAX);
        self.aborted_count
            .store(state.aborted.len() as u64, Ordering::SeqCst);
        self.min_active_xid.store(min_active, Ordering::SeqCst);
        self.active_count
            .store(state.active.len() as u64, Ordering::SeqCst);
    }

    #[inline]
    fn notify_active_waiters(&self) {
        if self.active_waiters.load(Ordering::Acquire) > 0 {
            let mut seq = self.active_wait_mu.lock();
            *seq = seq.wrapping_add(1);
            self.active_wait_cv.notify_all();
        }
    }

    /// Allocate a new xid and mark it active. Returns the xid for
    /// stamping onto `UnifiedEntity::xmin/xmax`.
    ///
    /// Allocation and the `active` insert happen together under the state
    /// write lock. This is load-bearing for first-committer-wins: a
    /// concurrent snapshot (state read lock) must never observe a
    /// *lower-numbered* still-running xid as absent from `active`. Were the
    /// `fetch_add` done outside the lock, a writer that grabbed the smaller
    /// xid could still be mid-`begin()` while a later transaction snapshots
    /// a larger xid — the smaller xid would be missing from `in_progress`,
    /// yet `xmin <= snapshot.xid`, so the snapshot would treat that
    /// concurrent (later possibly-committed) writer as visible. That both
    /// leaks an uncommitted row into a peer's read and lets two writers on
    /// the same row both commit. Serialising allocation under the lock
    /// guarantees any xid smaller than a taken snapshot's xid is already in
    /// `active` (or already finished), so `in_progress` is never short a
    /// concurrent writer.
    pub fn begin(&self) -> Xid {
        self.begin_inner(false, None)
    }

    /// Begin an autocommit update whose data publication is fenced by the
    /// durable result-cache epoch. Callers must retain that fence through WAL
    /// publication and finish the xid only after durable publication.
    #[doc(hidden)]
    pub fn begin_cache_coherent_update(&self) -> Xid {
        self.begin_inner(true, None)
    }

    /// [`begin`](Self::begin) for a writer that changes rows of `collection`
    /// only, such as an autocommit UPDATE or DELETE. A reader of another
    /// collection does not have to treat it as a writer that can have left
    /// its indexes behind.
    pub fn begin_in(&self, collection: &str) -> Xid {
        self.begin_inner(false, Some((collection, false)))
    }

    /// [`begin_cache_coherent_update`](Self::begin_cache_coherent_update)
    /// scoped like [`begin_in`](Self::begin_in).
    #[doc(hidden)]
    pub fn begin_cache_coherent_update_in(&self, collection: &str) -> Xid {
        self.begin_inner(true, Some((collection, false)))
    }

    /// [`begin_in`](Self::begin_in) for a writer that calls
    /// [`will_close`](Self::will_close) for every row version it closes.
    pub fn begin_listed_in(&self, collection: &str) -> Xid {
        self.begin_inner(false, Some((collection, true)))
    }

    /// [`begin_cache_coherent_update`](Self::begin_cache_coherent_update)
    /// listed like [`begin_listed_in`](Self::begin_listed_in).
    #[doc(hidden)]
    pub fn begin_cache_coherent_listed_in(&self, collection: &str) -> Xid {
        self.begin_inner(true, Some((collection, true)))
    }

    /// [`begin`](Self::begin) for a transaction that stays open between its
    /// statements. It counts as a writer of a collection only from the moment
    /// it reports the first change there with [`will_change`](Self::will_change),
    /// so one that only reads slows down nobody.
    pub fn begin_transaction(&self) -> Xid {
        self.begin_transaction_in(&mut self.state.write())
    }

    /// [`begin_transaction`](Self::begin_transaction) for a serializable one.
    /// It takes its number and its place among the commits at once, so one with
    /// a higher number, which its snapshot hides, never counts as committed
    /// before it began.
    pub fn begin_serializable(&self) -> Xid {
        let mut state = self.state.write();
        let xid = self.begin_transaction_in(&mut state);
        let began_at = state.serializable_commits;
        state.serializable.entry(xid).or_default().began_at = began_at;
        xid
    }

    fn begin_transaction_in(&self, state: &mut ManagerState) -> Xid {
        let mut pool = self.autocommit_pool.lock();
        pool.next = pool.end;
        let xid = self.next_xid.fetch_add(1, Ordering::Relaxed);
        state.transactions.insert(
            xid,
            OpenTransaction {
                since: std::time::Instant::now(),
                changed: HashMap::new(),
            },
        );
        state.active.insert(xid);
        self.sync_fast_visibility_atomics(state);
        self.visibility_revision.fetch_add(1, Ordering::Release);
        xid
    }

    /// The writer `xid` changes rows of `collection` from now on. A writer
    /// from [`begin`](Self::begin) already counts for every collection.
    ///
    /// Call it before the first row or index entry changes. Indexed reads
    /// depend on that order: they ask
    /// [`real_writer_of_began_after`](Self::real_writer_of_began_after) after
    /// the last index entry they read, so either they read none of the
    /// changes or they find the number stored here.
    pub fn will_change(&self, xid: Xid, collection: &str) {
        self.will_change_inner(xid, collection, false);
    }

    /// [`will_change`](Self::will_change) for a change that closes no row
    /// version, or calls [`will_close`](Self::will_close) for every one.
    pub fn will_change_listed(&self, xid: Xid, collection: &str) {
        self.will_change_inner(xid, collection, true);
    }

    fn will_change_inner(&self, xid: Xid, collection: &str, listed: bool) {
        let known = |state: &ManagerState| {
            state.transactions.get(&xid).is_none_or(|transaction| {
                transaction
                    .changed
                    .get(collection)
                    .is_some_and(|first| listed || !first.listed)
            })
        };
        if known(&self.state.read()) {
            return;
        }
        let mut state = self.state.write();
        if known(&state) {
            return;
        }
        let name = state.scoped_name(collection);
        let first = state
            .transactions
            .get_mut(&xid)
            .and_then(|transaction| transaction.changed.get_mut(collection));
        if let Some(first) = first {
            // Its first change here was listed and this one is not. A snapshot
            // that does not see it has it among the open ones or is older than
            // its first number.
            first.listed = false;
            let began = first.began;
            state.note_unlisted(&name, began);
            return;
        }
        // For a reader, a transaction that makes its first change here is a
        // writer that begins now: snapshots taken before are older than this
        // number, and later ones are not. No row carries it.
        let began = self.next_xid.fetch_add(1, Ordering::Relaxed);
        self.last_real_xid.fetch_max(began, Ordering::Release);
        let previous = state.last_scoped.insert(Arc::clone(&name), began);
        if !listed {
            state.note_unlisted(&name, began);
        }
        if let Some(transaction) = state.transactions.get_mut(&xid) {
            let first = FirstChange {
                began,
                previous: previous.unwrap_or(0),
                listed,
            };
            transaction.changed.insert(name, first);
        }
        self.visibility_revision.fetch_add(1, Ordering::Release);
    }

    /// The writer `xid`, which said that it lists its changes of `collection`,
    /// closes the row versions `rows` now. Call it before the first of them is
    /// stamped or leaves an index. A rollback leaves the entries: the versions
    /// are open again, and a reader that finds one twice drops the double.
    pub fn will_close<I>(&self, xid: Xid, collection: &str, rows: I)
    where
        I: IntoIterator<Item = ClosedVersion>,
        I::IntoIter: ExactSizeIterator,
    {
        let rows = rows.into_iter();
        if rows.len() == 0 {
            return;
        }
        let known = self.closed.read().get(collection).map(Arc::clone);
        let list = known.unwrap_or_else(|| {
            let mut lists = self.closed.write();
            Arc::clone(lists.entry(Arc::from(collection)).or_default())
        });
        let mut list = list.write();
        // Read with the list locked, so that the numbers never fall.
        let number = self.next_xid.load(Ordering::Relaxed);
        if rows.len() > CLOSED_ROWS_MAX / 2 {
            list.entries = Default::default();
            list.dropped = number;
            return;
        }
        list.make_room(rows.len(), || {
            self.oldest_live_required_xid().unwrap_or(number)
        });
        list.entries.extend(rows.map(|version| ClosedRow {
            number,
            writer: xid,
            version,
        }));
    }

    /// `collection` is dropped or loses all its rows: the memory of its list
    /// is free again, and older snapshots cannot use the list any more.
    pub fn forget_closed(&self, collection: &str) {
        if let Some(list) = self.closed.read().get(collection) {
            let mut list = list.write();
            list.entries = Default::default();
            list.dropped = self.next_xid.load(Ordering::Relaxed);
        }
    }

    /// The row versions of `collection` that somebody else closed and
    /// `snapshot` can still need, for a statement whose own numbers are `own`.
    /// `None` if that is not known or more than `max`: then only the
    /// collection itself tells.
    ///
    /// Together with the entries of an index this is complete if it is asked
    /// after the last entry was read. A version that the snapshot sees is
    /// either still in the index, or its writer listed it before it left.
    pub fn closed_since(
        &self,
        snapshot: &Snapshot,
        own: &HashSet<Xid>,
        collection: &str,
        max: usize,
    ) -> Option<Vec<ClosedVersion>> {
        let closed = self.closed_by_others_since(snapshot, own, collection, max)?;
        Some(closed.into_iter().map(|(_, version)| version).collect())
    }

    /// [`closed_since`](Self::closed_since), each version with the writer that
    /// listed it. That one can be open, committed or rolled back.
    pub fn closed_by_others_since(
        &self,
        snapshot: &Snapshot,
        own: &HashSet<Xid>,
        collection: &str,
        max: usize,
    ) -> Option<Vec<(Xid, ClosedVersion)>> {
        let opened_at = self.opened_at.load(Ordering::Acquire);
        if self.replays_changes.load(Ordering::Acquire)
            // Nothing is known about changes from before the start.
            || (opened_at != u64::MAX && snapshot.xid.saturating_add(1) < opened_at)
        {
            return None;
        }
        // The first number that a needed entry can have. An entry's number is
        // greater than its writer's, and that one is greater than the snapshot's.
        let mut first = snapshot.xid.saturating_add(2);
        {
            let state = self.state.read();
            if self.last_unscoped_xid.load(Ordering::Acquire) > snapshot.xid
                || state
                    .last_unlisted
                    .get(collection)
                    .is_some_and(|number| *number > snapshot.xid)
            {
                return None;
            }
            let pool = self.autocommit_pool.lock();
            for xid in &snapshot.in_progress {
                if own.contains(xid) || pool.reserved(*xid) {
                    continue;
                }
                match state.listed_since(*xid, collection) {
                    ControlFlow::Continue(None) => {}
                    ControlFlow::Continue(Some(began)) => first = first.min(began + 1),
                    ControlFlow::Break(()) => return None,
                }
            }
        }
        let Some(list) = self.closed.read().get(collection).map(Arc::clone) else {
            return Some(Vec::new());
        };
        let list = list.read();
        if list.dropped >= first {
            return None;
        }
        let start = list.entries.partition_point(|entry| entry.number < first);
        let mut rows = Vec::new();
        for entry in list.entries.range(start..) {
            let seen =
                entry.writer <= snapshot.xid && !snapshot.in_progress.contains(&entry.writer);
            if seen || own.contains(&entry.writer) {
                continue;
            }
            if rows.len() == max {
                return None;
            }
            rows.push((entry.writer, entry.version));
        }
        Some(rows)
    }

    /// All rows are read: every number from now on is one of this run.
    pub fn opened(&self) {
        self.opened_at
            .store(self.next_xid.load(Ordering::Relaxed), Ordering::Release);
    }

    /// Whether `xmax` closed its row version in this run and did not roll
    /// back, so that the version is listed or its writer counts as unlisted.
    pub fn closed_in_this_run(&self, xmax: Xid) -> bool {
        xmax >= self.opened_at.load(Ordering::Acquire) && !self.is_aborted(xmax)
    }

    /// Whether the writer `xid` counts as one that changes `collection`.
    pub fn counts_as_writer_of(&self, xid: Xid, collection: &str) -> bool {
        self.state.read().may_change(xid, collection)
    }

    fn begin_inner(&self, cache_coherent: bool, scope: Option<(&str, bool)>) -> Xid {
        let mut state = self.state.write();
        // A real writer advances beyond the reserved autocommit range. Retire
        // its unused slots so later inserts cannot receive older identities
        // and pin fresh statements' vacuum horizons behind committed deletes.
        let mut pool = self.autocommit_pool.lock();
        pool.next = pool.end;
        let xid = self.next_xid.fetch_add(1, Ordering::Relaxed);
        self.last_real_xid.fetch_max(xid, Ordering::Release);
        match scope {
            Some((collection, listed)) => {
                let collection = state.scoped_name(collection);
                state.last_scoped.insert(Arc::clone(&collection), xid);
                if !listed {
                    state.note_unlisted(&collection, xid);
                }
                state.remember_scope(xid, WriterScope::One { collection, listed });
            }
            None => {
                self.last_unscoped_xid.fetch_max(xid, Ordering::Release);
            }
        }
        state.active.insert(xid);
        if cache_coherent {
            state.cache_coherent_updates.insert(xid);
        }
        self.sync_fast_visibility_atomics(&state);
        self.visibility_revision.fetch_add(1, Ordering::Release);
        xid
    }

    /// Capture a fresh *read-committed* snapshot at this instant: sees every
    /// transaction that has committed so far and hides every still-active
    /// one. Unlike [`snapshot`], the caller supplies no xid — the snapshot
    /// id is the current allocator high-water mark, read *under the same
    /// state lock* that [`begin`] holds while it bumps the counter and
    /// inserts into `active`. That mutual exclusion is what makes the read
    /// atomic: a concurrent `begin()` is either wholly visible (counter
    /// bumped AND present in `active`, hence hidden as in-progress) or
    /// wholly invisible (neither) — never the torn state where its xid sits
    /// below the high-water mark yet is missing from `active`, which would
    /// leak an uncommitted writer as visible.
    ///
    /// Used for RMW pre-image reads that must always observe the latest
    /// committed row version rather than a pinned statement snapshot.
    pub fn fresh_read_snapshot(&self) -> Snapshot {
        // Fast reuse when writers are idle: avoid touching `state` and
        // `autocommit_pool` locks across concurrent read waves.
        if self.active_count.load(Ordering::Relaxed) == 0 {
            let snap = self.fresh_read_snapshot_arc();
            return (*snap).clone();
        }
        let state = self.state.read();
        self.fresh_read_snapshot_locked(&state)
    }

    /// Capture a fresh read-committed snapshot as a shared `Arc<Snapshot>`.
    ///
    /// Uses a `Relaxed` `active_count == 0` pre-check before touching the
    /// speculative snapshot cache so write-heavy stress pays zero MESI
    /// coherence bounce on `cached_read_snapshot`. Between commits, concurrent
    /// readers share the exact same `Arc<Snapshot>` without acquiring `state`
    /// or `autocommit_pool` locks or cloning `in_progress`.
    pub fn fresh_read_snapshot_arc(&self) -> Arc<Snapshot> {
        if self.active_count.load(Ordering::Relaxed) == 0 {
            let vis = self.visibility_revision.load(Ordering::Acquire);
            let issued = self.autocommit_issued.load(Ordering::Acquire);
            if let Some(hit) =
                self.cached_read_snapshot
                    .read()
                    .as_ref()
                    .and_then(|(c_vis, c_issued, snap)| {
                        (*c_vis == vis && *c_issued == issued).then(|| Arc::clone(snap))
                    })
            {
                if self.active_count.load(Ordering::Acquire) == 0
                    && self.visibility_revision.load(Ordering::Acquire) == vis
                    && self.autocommit_issued.load(Ordering::Acquire) == issued
                {
                    return hit;
                }
            }
            let (snap, state_was_idle) = {
                let state = self.state.read();
                (
                    Arc::new(self.fresh_read_snapshot_locked(&state)),
                    state.active.is_empty(),
                )
            };
            // Speculative publish only if no writer moved the epoch while we
            // captured the snapshot, using `try_write` to avoid reader stalls.
            if state_was_idle
                && self.active_count.load(Ordering::Acquire) == 0
                && self.visibility_revision.load(Ordering::Acquire) == vis
                && self.autocommit_issued.load(Ordering::Acquire) == issued
            {
                if let Some(mut cache) = self.cached_read_snapshot.try_write() {
                    *cache = Some((vis, issued, Arc::clone(&snap)));
                }
            }
            return snap;
        }
        let state = self.state.read();
        Arc::new(self.fresh_read_snapshot_locked(&state))
    }

    /// A [`fresh_read_snapshot`](Self::fresh_read_snapshot) that hides only
    /// transactions in flight: the numbers reserved for later autocommit
    /// inserts are given up first, as [`begin`](Self::begin) does.
    pub fn fresh_snapshot_of_active(&self) -> Snapshot {
        let state = self.state.read();
        let mut pool = self.autocommit_pool.lock();
        pool.next = pool.end;
        // A cached snapshot still lists the numbers.
        self.autocommit_issued.fetch_add(1, Ordering::Release);
        Snapshot {
            xid: self.next_xid.load(Ordering::Relaxed).saturating_sub(1),
            in_progress: state.active.iter().copied().collect(),
        }
    }

    fn fresh_read_snapshot_locked(&self, state: &ManagerState) -> Snapshot {
        let pool = self.autocommit_pool.lock();
        // Visibility uses an inclusive bound. The allocator points at the
        // next, not the last, xid; including it admits the next future writer.
        let xid = self.next_xid.load(Ordering::Relaxed).saturating_sub(1);
        let mut in_progress: HashSet<Xid> = state.active.iter().copied().collect();
        // Reserved-but-unissued pool slots are future writers even though
        // their numbers can be below this snapshot's high-water mark.
        in_progress.extend(pool.next..pool.end);
        Snapshot { xid, in_progress }
    }

    /// Whether `snapshot` hides a writer that may already have written.
    ///
    /// Every read snapshot lists the reserved-but-unissued autocommit slots
    /// in `in_progress`, so a row written with one of them later stays
    /// invisible. Until a slot is issued it has written nothing, and no index
    /// can be behind it. A slot issued since the snapshot was taken counts as
    /// a writer here, so the answer only errs towards `true`.
    pub fn snapshot_hides_writers(&self, snapshot: &Snapshot) -> bool {
        let pool = self.autocommit_pool.lock();
        snapshot
            .in_progress
            .iter()
            .any(|xid| !(pool.next..pool.end).contains(xid))
    }

    /// Whether `snapshot` hides a transaction that can have removed index
    /// entries: one begun with [`begin`](Self::begin) and still in flight when
    /// the snapshot was taken.
    ///
    /// An autocommit INSERT draws its xid from the reserved pool. It adds rows
    /// and their index entries and removes none, so it cannot leave an index
    /// behind this snapshot whether it ran before or after it was taken.
    ///
    /// Once a change was replayed with a pool xid
    /// ([`allocate_replayed_xid`](Self::allocate_replayed_xid)) the pool no
    /// longer serves inserts alone, and this answers like
    /// [`snapshot_hides_writers`](Self::snapshot_hides_writers).
    pub fn snapshot_hides_real_writers(&self, snapshot: &Snapshot) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            return self.snapshot_hides_writers(snapshot);
        }
        let state = self.state.read();
        let pool = self.autocommit_pool.lock();
        snapshot
            .in_progress
            .iter()
            .any(|xid| !pool.reserved(*xid) && state.may_have_changed(*xid))
    }

    /// Whether a transaction was begun with [`begin`](Self::begin) after
    /// `snapshot` was taken. Autocommit inserts do not count; see
    /// [`snapshot_hides_real_writers`](Self::snapshot_hides_real_writers).
    pub fn real_writer_began_after(&self, snapshot: &Snapshot) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            let current = self.fresh_read_snapshot();
            return self.oldest_active_xid().is_some()
                || snapshot.xid != current.xid
                || snapshot.in_progress != current.in_progress;
        }
        self.last_real_xid.load(Ordering::Acquire) > snapshot.xid
    }

    /// [`snapshot_hides_real_writers`](Self::snapshot_hides_real_writers)
    /// for a reader of `collection`: a hidden writer that named another
    /// collection when it began ([`begin_in`](Self::begin_in)) does not count.
    pub fn snapshot_hides_real_writers_of(&self, snapshot: &Snapshot, collection: &str) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            return self.snapshot_hides_writers(snapshot);
        }
        let state = self.state.read();
        let pool = self.autocommit_pool.lock();
        snapshot
            .in_progress
            .iter()
            .any(|xid| !pool.reserved(*xid) && state.may_change(*xid, collection))
    }

    /// Waits, at most `wait`, until no real writer that can change
    /// `collection` is in flight. Returns whether that was reached. A
    /// statement that would otherwise scan the collection because such a
    /// writer is hidden from its snapshot can wait the few milliseconds the
    /// writer takes and read a fresh snapshot instead. It does not wait for a
    /// transaction that will not end soon.
    pub fn await_real_writers_of(&self, collection: &str, wait: std::time::Duration) -> bool {
        // `None`: nobody. `Some(true)`: one that will not end soon.
        let pending = || {
            let state = self.state.read();
            let mut writers = state
                .active
                .iter()
                .filter(|xid| state.may_change(**xid, collection))
                .peekable();
            writers.peek()?;
            Some(writers.any(|xid| {
                state
                    .transactions
                    .get(xid)
                    .is_some_and(|transaction| transaction.since.elapsed() >= SHORT_TRANSACTION_MAX)
            }))
        };
        self.await_writers(wait, pending)
    }

    /// Waits, at most `wait`, until the transaction `xid` has committed or
    /// rolled back. Returns whether that was reached.
    pub fn await_finished(&self, xid: Xid, wait: std::time::Duration) -> bool {
        self.await_writers(wait, || self.is_active(xid).then_some(false))
    }

    /// Waits, at most `wait`, until `pending` is `None`, which can only happen
    /// when an active transaction ends. `Some(true)` gives up at once: one of
    /// them will not end soon.
    fn await_writers(&self, wait: std::time::Duration, pending: impl Fn() -> Option<bool>) -> bool {
        match pending() {
            None => return true,
            Some(true) => return false,
            Some(false) => {}
        }
        struct WaiterGuard<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.active_waiters.fetch_add(1, Ordering::AcqRel);
        let _guard = WaiterGuard(&self.active_waiters);

        let deadline = std::time::Instant::now() + wait;
        loop {
            let seq = *self.active_wait_mu.lock();
            match pending() {
                None => return true,
                Some(true) => return false,
                Some(false) => {}
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            let mut mu = self.active_wait_mu.lock();
            if *mu == seq {
                let _ = self.active_wait_cv.wait_until(&mut mu, deadline);
            }
        }
    }

    /// [`real_writer_began_after`](Self::real_writer_began_after) for a
    /// reader of `collection`; see
    /// [`snapshot_hides_real_writers_of`](Self::snapshot_hides_real_writers_of).
    pub fn real_writer_of_began_after(&self, snapshot: &Snapshot, collection: &str) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            return self.real_writer_began_after(snapshot);
        }
        self.last_unscoped_xid.load(Ordering::Acquire) > snapshot.xid
            || self
                .state
                .read()
                .last_scoped
                .get(collection)
                .is_some_and(|xid| *xid > snapshot.xid)
    }

    /// [`snapshot_hides_real_writers_of`](Self::snapshot_hides_real_writers_of)
    /// and [`real_writer_of_began_after`](Self::real_writer_of_began_after)
    /// for a statement inside of a transaction, whose numbers are `own`:
    /// whether anybody else can have changed index entries of `collection`
    /// that `snapshot` still needs. The changes of the transaction itself are
    /// in the indexes and are what its statements must see.
    ///
    /// A transaction can stay open for long, so everything unknown counts as a
    /// change: a writer that named no collection, one that is no longer in the
    /// bounded history, and a savepoint that was rolled back.
    pub fn others_changed(
        &self,
        snapshot: &Snapshot,
        own: &HashSet<Xid>,
        collection: &str,
    ) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            return true;
        }
        let state = self.state.read();
        if self.last_unscoped_xid.load(Ordering::Acquire) > snapshot.xid
            || own.iter().any(|xid| !state.transactions.contains_key(xid))
        {
            return true;
        }
        {
            let pool = self.autocommit_pool.lock();
            if snapshot.in_progress.iter().any(|xid| {
                !own.contains(xid) && !pool.reserved(*xid) && state.may_change(*xid, collection)
            }) {
                return true;
            }
        }
        // The newest writers of the collection may be the transaction itself.
        let mut newest = state.last_scoped.get(collection).copied().unwrap_or(0);
        while newest > snapshot.xid {
            let first_change = own.iter().find_map(|xid| {
                state
                    .transactions
                    .get(xid)?
                    .changed
                    .get(collection)
                    .filter(|first| first.began == newest)
            });
            match first_change {
                Some(first) => newest = first.previous,
                None => return true,
            }
        }
        false
    }

    /// An index of `collection` is built now. For the snapshots taken before,
    /// that is like a change of the collection: the index can lack the entry
    /// of a row version that only they still see. Call it before the first
    /// entry can be read; see [`will_change`](Self::will_change).
    pub fn index_built(&self, collection: &str) {
        let xid = self.begin_in(collection);
        self.commit(xid);
    }

    /// [`allocate_committed_xid`](Self::allocate_committed_xid) for a
    /// replayed change, which can be an update or a delete. See
    /// [`snapshot_hides_real_writers`](Self::snapshot_hides_real_writers).
    pub fn allocate_replayed_xid(&self) -> Xid {
        self.replays_changes.store(true, Ordering::Release);
        self.allocate_committed_xid()
    }

    /// Whether a change was replayed with [`allocate_replayed_xid`](Self::allocate_replayed_xid).
    /// Such an id counts as committed before its change is written, so a new
    /// snapshot can show one half of a replayed update.
    pub fn replays_changes(&self) -> bool {
        self.replays_changes.load(Ordering::Acquire)
    }

    /// Capture and register under the same lock used by GC cutoff selection.
    /// Registering only when the snapshot is installed leaves a capture-to-read
    /// interval in which a committed writer's old versions can be reclaimed.
    pub fn fresh_retained_snapshot(self: &Arc<Self>) -> (Snapshot, SnapshotRetentionGuard) {
        let mut state = self.state.write();
        let snapshot = self.fresh_read_snapshot_locked(&state);
        let guard = self.retain_snapshot_locked(&snapshot, &mut state);
        (snapshot, guard)
    }

    /// Retain a snapshot already protected by its parent transaction, outer
    /// statement frame, or historical reference while transferring ownership.
    pub fn retain_snapshot(
        self: &Arc<Self>,
        snapshot: Snapshot,
    ) -> (Snapshot, SnapshotRetentionGuard) {
        let mut state = self.state.write();
        let guard = self.retain_snapshot_locked(&snapshot, &mut state);
        (snapshot, guard)
    }

    fn retain_snapshot_locked(
        self: &Arc<Self>,
        snapshot: &Snapshot,
        state: &mut ManagerState,
    ) -> SnapshotRetentionGuard {
        // Deletes already visible to the snapshot need no old version. An
        // excluded writer can be older than its inclusive high-water mark.
        let horizon = snapshot
            .in_progress
            .iter()
            .copied()
            .fold(snapshot.xid.saturating_add(1), Xid::min);
        *state.statement_horizons.entry(horizon).or_default() += 1;
        SnapshotRetentionGuard {
            manager: Arc::clone(self),
            horizon,
        }
    }

    /// Capture a point-in-time snapshot. Must be called after `begin()`
    /// when using SnapshotIsolation/Serializable. ReadCommitted refreshes
    /// this per statement via the same call.
    pub fn snapshot(&self, xid: Xid) -> Snapshot {
        let mut state = self.state.write();
        // Active xids other than our own appear as "in-progress" to us.
        let pool = self.autocommit_pool.lock();
        let mut in_progress: HashSet<Xid> =
            state.active.iter().copied().filter(|&x| x != xid).collect();
        in_progress.extend(pool.next..pool.end);
        if state.active.contains(&xid) {
            let horizon = in_progress.iter().copied().fold(xid, Xid::min);
            state
                .snapshot_horizons
                .entry(xid)
                .and_modify(|previous| *previous = (*previous).min(horizon))
                .or_insert(horizon);
        }
        Snapshot { xid, in_progress }
    }

    /// Mark a transaction as committed. Its writes become visible to
    /// future snapshots; earlier snapshots keep their own view.
    pub fn commit(&self, xid: Xid) {
        self.commit_all([xid]);
    }

    /// Commit all numbers of one transaction, those of its savepoints too, in
    /// one step: a snapshot sees all of its changes or none.
    pub fn commit_all(&self, xids: impl IntoIterator<Item = Xid>) {
        let mut state = self.state.write();
        let commits = state.serializable_commits + 1;
        let (mut any_active, mut any_change, mut serializable) = (false, false, false);
        for xid in xids {
            self.logged.lock().remove(&xid);
            state.contested_predecessors.remove(&xid);
            let was_active = state.active.remove(&xid);
            state.finish_transaction(xid);
            state.cache_coherent_updates.remove(&xid);
            state.snapshot_horizons.remove(&xid);
            // Also clear from aborted set in case of prior rollback_to call
            // that touched this xid (defensive; normally a no-op).
            let was_aborted = state.aborted.remove(&xid);
            any_active |= was_active;
            any_change |= was_active || was_aborted;
            if let Some(ssi) = state.serializable.get_mut(&xid) {
                ssi.committed_at = Some(commits);
                serializable = true;
            }
        }
        if any_change {
            self.sync_fast_visibility_atomics(&state);
            self.visibility_revision.fetch_add(1, Ordering::Release);
        }
        if serializable {
            // One transaction counts once, however many savepoints it had.
            state.serializable_commits = commits;
            self.prune_serializable_state(&mut state);
        }
        drop(state);
        if any_active {
            self.notify_active_waiters();
        }
        #[cfg(test)]
        AFTER_COMMIT.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook(self);
            }
        });
    }

    /// Allocate an xid that is *born committed* — for autocommit
    /// callers (`MutationEngine::append_one`) that previously paid two
    /// `state.write()` lock acquisitions per row to insert-then-remove
    /// from the active set.
    ///
    /// The returned xid is never inserted into `active` and never into
    /// `aborted`, which matches the steady state of the legacy
    /// `begin()/commit()` pair when called back-to-back: the xid leaves
    /// the manager's tracking sets unobservably. Concurrent readers
    /// therefore see it as an already-committed transaction once
    /// `xmin <= snapshot.xid`, which is exactly the semantics the
    /// autocommit path needs.
    ///
    /// Implementation: a small reservation pool (`AUTOCOMMIT_POOL_BATCH`
    /// xids) is reserved with one `fetch_add`. Each caller hands itself
    /// the next xid via a single atomic. When the pool drains, the
    /// next caller serialises briefly through `autocommit_pool_refill`
    /// to bump the window, then falls back into the lock-free hot path.
    ///
    /// Durability note: this method does NOT make the row durable —
    /// it only allocates the identifier. The caller must complete the
    /// usual WAL-append + fsync cycle before acknowledging the write.
    /// Pre-allocating the xid is safe because the xid carries no
    /// promise that any row exists; it's just a number for `xmin`.
    pub fn allocate_committed_xid(&self) -> Xid {
        let mut pool = self.autocommit_pool.lock();
        if pool.next >= pool.end {
            // Reserve the next contiguous range. A single
            // `fetch_add(BATCH)` on the global counter — equivalent to
            // BATCH back-to-back `begin()` calls in terms of xid
            // numbering, but with zero `state.write()` traffic.
            let start = self
                .next_xid
                .fetch_add(AUTOCOMMIT_POOL_BATCH, Ordering::Relaxed);
            pool.next = start;
            pool.end = start + AUTOCOMMIT_POOL_BATCH;
            if pool.batches.len() == AUTOCOMMIT_POOL_BATCH_HISTORY {
                pool.batches.pop_front();
            }
            pool.batches.push_back(start);
        }
        let xid = pool.next;
        pool.next += 1;
        self.autocommit_issued.fetch_add(1, Ordering::Release);
        xid
    }

    /// Mark a transaction as rolled back. Its writes MUST stay hidden
    /// from every future read — `is_visible` consults the aborted set
    /// before honouring a row's `xmin`.
    pub fn rollback(&self, xid: Xid) {
        let mut state = self.state.write();
        self.logged.lock().remove(&xid);
        state.contested_predecessors.remove(&xid);
        state.snapshot_horizons.remove(&xid);
        let was_active = state.active.remove(&xid);
        state.finish_transaction(xid);
        state.cache_coherent_updates.remove(&xid);
        let newly_aborted = state.aborted.insert(xid);
        self.undoing.lock().remove(&xid);
        if newly_aborted && !was_active {
            state.untracked_visibility_revision = state
                .untracked_visibility_revision
                .checked_add(1)
                .expect("visibility invalidation counter must not overflow");
        }
        if was_active || newly_aborted {
            self.sync_fast_visibility_atomics(&state);
            self.visibility_revision.fetch_add(1, Ordering::Release);
        }
        if let Some(ssi) = state.serializable.remove(&xid) {
            self.serializable_bytes
                .fetch_sub(ssi.bytes, Ordering::Relaxed);
            for ssi in state.serializable.values_mut() {
                ssi.incoming_rw.remove(&xid);
                ssi.outgoing_rw.remove(&xid);
            }
            self.prune_serializable_state(&mut state);
        }
        drop(state);
        if was_active {
            self.notify_active_waiters();
        }
    }

    pub fn record_serializable_read(&self, reader: Xid, collection: &str, logical_id: EntityId) {
        let mut state = self.state.write();
        if let Some(ssi) = state.serializable.get_mut(&reader) {
            if ssi.read_set.insert((collection.to_string(), logical_id)) {
                self.count_serializable(ssi, entry_bytes::<LogicalRowKey>([collection, "", ""]));
            }
        }
    }

    pub fn record_serializable_vault_read(
        &self,
        reader: Xid,
        collection: &str,
        tenant: Option<&str>,
        key: Option<&str>,
    ) {
        if let Some(ssi) = self.state.write().serializable.get_mut(&reader) {
            if ssi.vault_reads.insert((
                collection.into(),
                tenant.map(str::to_owned),
                key.map(str::to_owned),
            )) {
                let texts = [collection, tenant.unwrap_or(""), key.unwrap_or("")];
                self.count_serializable(ssi, entry_bytes::<VaultKey>(texts));
            }
        }
    }

    pub fn serializable_vault_commit_would_be_dangerous(
        &self,
        writer: Xid,
        write_set: &HashSet<VaultKey>,
    ) -> bool {
        let mut state = self.state.write();
        let Some(ssi) = state.serializable.get_mut(&writer) else {
            return false;
        };
        for written in write_set {
            if ssi.vault_writes.insert(written.clone()) {
                let (collection, tenant, key) = written;
                let texts = [collection, tenant.as_deref().unwrap_or(""), key];
                self.count_serializable(ssi, entry_bytes::<VaultKey>(texts));
            }
        }
        Self::serializable_writer_would_be_dangerous(&mut state, writer)
    }

    pub fn serializable_commit_would_be_dangerous(
        &self,
        writer: Xid,
        write_set: &HashSet<LogicalRowKey>,
    ) -> bool {
        if write_set.is_empty() {
            return false;
        }

        let mut state = self.state.write();
        let Some(ssi) = state.serializable.get_mut(&writer) else {
            return false;
        };
        for written in write_set {
            if ssi.write_set.insert(written.clone()) {
                let bytes = entry_bytes::<LogicalRowKey>([&written.0, "", ""]);
                self.count_serializable(ssi, bytes);
            }
        }
        Self::serializable_writer_would_be_dangerous(&mut state, writer)
    }

    fn count_serializable(&self, ssi: &mut SerializableTxnState, bytes: u64) {
        ssi.bytes += bytes;
        self.serializable_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Memory for the lists of what serializable transactions read and changed.
    pub fn serializable_bytes(&self) -> u64 {
        self.serializable_bytes.load(Ordering::Relaxed)
    }

    fn serializable_writer_would_be_dangerous(state: &mut ManagerState, writer: Xid) -> bool {
        let own = &state.serializable[&writer];
        let mut readers = Vec::new();
        let mut overwriters = Vec::new();
        for (&xid, other) in &state.serializable {
            if xid == writer || own.began_after(other) {
                continue;
            }
            if other.read_a_change_of(own) {
                readers.push(xid);
            }
            // At the COMMIT of `xid` this transaction had possibly not read
            // the row yet. It reads the version of its snapshot, whenever.
            if other.committed_at.is_some() && own.read_a_change_of(other) {
                overwriters.push(xid);
            }
        }
        for xid in overwriters {
            if let Some(other) = state.serializable.get_mut(&xid) {
                other.incoming_rw.insert(writer);
            }
            if let Some(own) = state.serializable.get_mut(&writer) {
                own.outgoing_rw.insert(xid);
            }
        }
        for reader in readers {
            if let Some(reader_state) = state.serializable.get_mut(&reader) {
                reader_state.outgoing_rw.insert(writer);
            }
            if let Some(writer_state) = state.serializable.get_mut(&writer) {
                writer_state.incoming_rw.insert(reader);
            }
        }

        let Some(writer_state) = state.serializable.get(&writer) else {
            return false;
        };
        let has_incoming = !writer_state.incoming_rw.is_empty();
        let has_outgoing_to_committed = writer_state.outgoing_rw.iter().any(|xid| {
            state
                .serializable
                .get(xid)
                .is_some_and(|ssi| ssi.committed_at.is_some())
        });
        has_incoming && has_outgoing_to_committed
    }

    fn prune_serializable_state(&self, state: &mut ManagerState) {
        // A committed one matters only to those that began before its COMMIT.
        let open = state.serializable.values();
        let oldest = open
            .filter(|ssi| ssi.committed_at.is_none())
            .map(|ssi| ssi.began_at)
            .min()
            .unwrap_or(u64::MAX);
        state.serializable.retain(|_, ssi| {
            let wanted = ssi.committed_at.is_none_or(|at| at > oldest);
            if !wanted {
                self.serializable_bytes
                    .fetch_sub(ssi.bytes, Ordering::Relaxed);
            }
            wanted
        });
    }

    /// Whether every transaction in a projection is visible to this snapshot.
    pub fn snapshot_covers_count(&self, snapshot: &Snapshot, min: Xid, max: Xid) -> bool {
        let affects_count = |xid: &Xid| (min..=max).contains(xid);
        max <= snapshot.xid
            && !snapshot.in_progress.iter().any(affects_count)
            && (self.aborted_count.load(Ordering::Acquire) == 0
                || !self.state.read().aborted.iter().any(affects_count))
    }

    /// Is this xid known to have rolled back? Called by the read path to
    /// skip tuples whose creator never committed.
    ///
    /// Lock-free when `aborted_count == 0` (`M-14`): `rollback()` publishes
    /// `aborted_count > 0` with `SeqCst` under `state.write()` before releasing
    /// the lock or advancing `min_active_xid`, so a reader observing `0` is
    /// guaranteed no aborted xids exist without touching `self.state.read()`.
    #[inline]
    pub fn is_aborted(&self, xid: Xid) -> bool {
        if self.aborted_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.state.read().aborted.contains(&xid)
    }

    /// `xid` undoes its changes now and rolls back after that. A row it marked
    /// as replaced or deleted can bear the mark of a later writer: that writer's
    /// own undo must not put the mark of `xid` back, which nobody would remove.
    /// Only for a writer that rolls back as a whole.
    ///
    /// Call it in the hold of the publication lock in which rows are undone.
    pub fn note_undoing(&self, xid: Xid) {
        if self.is_active(xid) {
            self.undoing.lock().insert(xid);
        }
    }

    /// Whether `xid` has rolled back or is doing so.
    pub fn is_undone(&self, xid: Xid) -> bool {
        // `rollback` records the xid as aborted before it leaves this set.
        self.undoing.lock().contains(&xid) || self.is_aborted(xid)
    }

    /// The commit record of `xid` is in the log, and the writer commits as soon
    /// as it is on disk. A checkpoint cuts that record from the log, so it must
    /// save the changes as committed. Readers still do not see them.
    ///
    /// Call it in the same hold of the publication lock as the changes and their
    /// record: a checkpoint in between would save neither, and the next one would
    /// not notice the mark.
    pub fn note_logged(&self, xid: Xid) {
        self.logged.lock().insert(xid);
    }

    /// Unfinished writers must be rolled back in a crash-recoverable checkpoint,
    /// without changing their live transaction state or their readers.
    pub fn checkpoint_excluded_state(&self) -> (u64, HashSet<Xid>) {
        let (revision, excluded, _) = self.checkpoint_projection_state();
        (revision, excluded)
    }

    pub fn checkpoint_projection_state(&self) -> (u64, HashSet<Xid>, u64) {
        let state = self.state.read();
        let mut excluded = state.aborted.clone();
        let logged = self.logged.lock();
        excluded.extend(state.active.iter().filter(|xid| !logged.contains(*xid)));
        drop(logged);
        (
            self.visibility_revision.load(Ordering::Acquire),
            excluded,
            state.untracked_visibility_revision,
        )
    }

    /// Is this xid still active?
    #[inline]
    pub fn is_active(&self, xid: Xid) -> bool {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.state.read().active.contains(&xid)
    }

    /// Lock-free-first autocommit visibility check for point reads.
    ///
    /// When replay is inactive and no aborted transactions are recorded, any
    /// `xmin < min_active_xid` (with `xmax == 0`) is guaranteed committed and
    /// any `xmax < min_active_xid` is guaranteed deleted with zero lock
    /// acquisitions or shared cache-line bouncing across CPU cores. Falls back
    /// seamlessly to `state.read()` whenever aborted xids exist or an xid lies
    /// at/above `min_active_xid`.
    pub fn try_autocommit_point_visible(&self, xmin: Xid, xmax: Xid) -> Option<bool> {
        if self.replays_changes.load(Ordering::Acquire) {
            return None;
        }
        // Load `min_active_xid` BEFORE `aborted_count` (SeqCst Dekker pair
        // with `sync_fast_visibility_atomics` so a concurrent rollback cannot
        // slip past the fast path).
        let min_active = self.min_active_xid.load(Ordering::SeqCst);
        if self.aborted_count.load(Ordering::SeqCst) == 0 {
            if xmax == XID_NONE {
                if xmin == XID_NONE || xmin < min_active {
                    return Some(true);
                }
            } else if xmax < min_active {
                return Some(false);
            }
        }
        let state = self.state.read();
        if xmin != XID_NONE && (state.active.contains(&xmin) || state.aborted.contains(&xmin)) {
            return Some(false);
        }
        if xmax != XID_NONE && !state.active.contains(&xmax) && !state.aborted.contains(&xmax) {
            return Some(false);
        }
        Some(true)
    }

    /// Returns `true` iff no active writers exist and replay is inactive.
    pub fn is_idle_for_point_read(&self) -> bool {
        !self.replays_changes.load(Ordering::Acquire)
            && self.active_count.load(Ordering::Acquire) == 0
    }

    pub fn record_contested_predecessor(&self, row: EntityId, epoch: Option<u64>, writer: Xid) {
        let mut state = self.state.write();
        if state.active.contains(&writer) {
            state
                .contested_predecessors
                .entry(writer)
                .or_default()
                .insert((row, epoch));
        }
    }

    pub(super) fn hides_contested_predecessor(
        &self,
        row: EntityId,
        epoch: Option<u64>,
        own: &HashSet<Xid>,
    ) -> bool {
        if own.is_empty() {
            return false;
        }
        let state = self.state.read();
        own.iter().any(|xid| {
            state.contested_predecessors.get(xid).is_some_and(|rows| {
                rows.contains(&(row, None)) || (epoch.is_some() && rows.contains(&(row, epoch)))
            })
        })
    }

    /// Unique-key admission uses current transaction outcomes, not the
    /// reader's snapshot. An invisible active/newly committed writer still
    /// reserves its key; an aborted creator or completed replacement does not.
    pub fn row_reserves_unique_key(&self, xmin: Xid, xmax: Xid, own_xids: &HashSet<Xid>) -> bool {
        // Lock-free Dekker pair with `sync_fast_visibility_atomics` (`aborted_count`
        // stored `SeqCst` before `active_count` drops to `0`): if `active_count == 0`
        // and `aborted_count == 0`, every existing tuple is committed live iff
        // `xmax == 0` and committed deleted iff `xmax != 0`.
        if self.active_count.load(Ordering::SeqCst) == 0
            && self.aborted_count.load(Ordering::SeqCst) == 0
        {
            return xmax == 0;
        }
        let state = self.state.read();
        if state.aborted.contains(&xmin) {
            return false;
        }
        if state.active.contains(&xmin) && !own_xids.contains(&xmin) {
            return true;
        }
        if xmax == 0 || state.aborted.contains(&xmax) {
            return true;
        }
        !own_xids.contains(&xmax) && state.active.contains(&xmax)
    }

    /// Snapshot of every still-active xid (for VACUUM oldest-active-xid
    /// calculation — any row with `xmax < min(active)` is reclaimable).
    pub fn oldest_active_xid(&self) -> Option<Xid> {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.state.read().active.first().copied()
    }

    /// Whether an active writer lacks the durable result-cache epoch fence.
    #[doc(hidden)]
    pub fn has_cache_unsafe_active_xids(&self) -> bool {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        let state = self.state.read();
        state.active.len() != state.cache_coherent_updates.len()
    }

    /// GC must preserve writers excluded by an active reader's snapshot, even
    /// when those writers have since committed and left the active set.
    pub fn oldest_required_xid(&self) -> Option<Xid> {
        let state = self.state.read();
        state
            .active
            .iter()
            .chain(state.snapshot_horizons.values())
            .chain(state.statement_horizons.keys())
            .chain(state.pinned.keys())
            .copied()
            .min()
    }

    /// Like [`oldest_required_xid`](Self::oldest_required_xid), but ignores
    /// durable pins (VCS commit horizons). Only live transactions and captured
    /// statement snapshots count. History that no `AS OF` read can address,
    /// such as rows of a collection outside the VCS, is reclaimable against it.
    pub fn oldest_live_required_xid(&self) -> Option<Xid> {
        let state = self.state.read();
        state
            .active
            .iter()
            .chain(state.snapshot_horizons.values())
            .chain(state.statement_horizons.keys())
            .copied()
            .min()
    }

    /// Oldest externally pinned xid. Pinned snapshots behave like active
    /// snapshots for VACUUM: any tuple visible to that xid must survive even
    /// when no SQL transaction is currently active.
    pub fn oldest_pinned_xid(&self) -> Option<Xid> {
        self.state.read().pinned.keys().copied().min()
    }

    /// Return the next xid that would be allocated. Useful for diagnostics
    /// and for VACUUM to know the upper bound of aborted-xid retention.
    pub fn peek_next_xid(&self) -> Xid {
        self.next_xid.load(Ordering::Relaxed)
    }

    /// Advance the allocator so future snapshots consider an xid
    /// recovered from storage/WAL to be in the committed past.
    pub fn observe_committed_xid(&self, xid: Xid) {
        if xid == XID_NONE {
            return;
        }
        // Replay can import an xid from our still-unused reservation range.
        // Retire those slots before publishing the floor: they must neither
        // hide the recovered row in fresh snapshots nor be allocated again.
        // Captured snapshots retain their original exclusions.
        let mut pool = self.autocommit_pool.lock();
        let target = xid.saturating_add(1);
        pool.next = pool.next.max(target.min(pool.end));
        let mut current = self.next_xid.load(Ordering::Relaxed);
        while current < target {
            match self.next_xid.compare_exchange(
                current,
                target,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
        // Invalidate any idle cached read snapshot that excluded `xid`.
        self.autocommit_issued.fetch_add(1, Ordering::Release);
    }

    /// Prune outcomes only after the caller has removed or normalized every
    /// physical version that references them across all collections and models.
    /// A snapshot cutoff alone is insufficient: an aborted insert with xmin=x
    /// becomes visible again if x is forgotten while that version still exists.
    /// Pinned xids remain retained for higher-level references.
    pub fn prune_aborted(&self, below: Xid) {
        let mut state = self.state.write();
        let ManagerState {
            aborted, pinned, ..
        } = &mut *state;
        let previous = aborted.len();
        aborted.retain(|&x| x >= below || pinned.contains_key(&x));
        if previous != aborted.len() {
            self.sync_fast_visibility_atomics(&state);
            self.visibility_revision.fetch_add(1, Ordering::Release);
        }
    }

    /// Pin an xid so its row versions stay reclaim-safe across VACUUM.
    /// Reference-counted — call `unpin` once per `pin` to release.
    pub fn pin(&self, xid: Xid) {
        if xid == XID_NONE {
            return;
        }
        let mut state = self.state.write();
        *state.pinned.entry(xid).or_insert(0) += 1;
    }

    /// Decrement an xid's pin count. At zero it is removed and becomes
    /// VACUUM-eligible again. No-op if the xid was never pinned.
    pub fn unpin(&self, xid: Xid) {
        if xid == XID_NONE {
            return;
        }
        let mut state = self.state.write();
        if let Some(count) = state.pinned.get_mut(&xid) {
            if *count <= 1 {
                state.pinned.remove(&xid);
            } else {
                *count -= 1;
            }
        }
    }

    /// Is this xid currently pinned?
    pub fn is_pinned(&self, xid: Xid) -> bool {
        self.state.read().pinned.contains_key(&xid)
    }

    /// Current pin count for an xid (0 if not pinned). Diagnostic only.
    pub fn pin_count(&self, xid: Xid) -> u32 {
        self.state.read().pinned.get(&xid).copied().unwrap_or(0)
    }
}

impl Default for SnapshotManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xids_are_monotonic() {
        let m = SnapshotManager::new();
        let a = m.begin();
        let b = m.begin();
        let c = m.begin();
        assert!(a < b && b < c);
    }

    #[test]
    fn serializable_history_goes_with_the_oldest_transaction_that_needs_it() {
        let m = SnapshotManager::new();
        let kept = || m.state.read().serializable.len();
        let commits = |id| {
            let xid = m.begin_serializable();
            m.record_serializable_read(xid, "t", EntityId::new(id));
            let changed = HashSet::from([("t".to_string(), EntityId::new(id))]);
            assert!(!m.serializable_commit_would_be_dangerous(xid, &changed));
            m.commit(xid);
        };
        // Open for the whole test, but it compares nothing.
        let other_isolation = m.begin();
        commits(1);
        assert_eq!((kept(), m.serializable_bytes()), (0, 0));

        let old = m.begin_serializable();
        commits(1);
        commits(2);
        let young = m.begin_serializable();
        commits(3);
        assert_eq!(kept(), 5);
        // Each of the three committed ones read one row and changed it.
        let one = m.serializable_bytes() / 3;
        assert!(one >= 2 * std::mem::size_of::<LogicalRowKey>() as u64);
        m.rollback(old);
        assert_eq!(kept(), 2, "the young one and what committed after it began");
        assert_eq!(m.serializable_bytes(), one);
        m.record_serializable_read(young, "t", EntityId::new(1));
        m.record_serializable_read(young, "t", EntityId::new(1));
        assert_eq!(m.serializable_bytes(), one + one / 2, "a row counts once");
        m.commit(young);
        assert_eq!((kept(), m.serializable_bytes()), (0, 0));
        m.commit(other_isolation);
    }

    /// A transaction with a higher number is hidden from the snapshot, so its
    /// COMMIT must never count as one from before the lower number began.
    #[test]
    fn serializable_transactions_begin_in_the_order_of_their_numbers() {
        let m = SnapshotManager::new();
        let start = std::sync::Barrier::new(4);
        let begin_and_commit = || {
            start.wait();
            let mut begun = Vec::new();
            for _ in 0..5_000 {
                let xid = m.begin_serializable();
                begun.push((xid, m.state.read().serializable[&xid].began_at));
                m.commit(xid);
            }
            begun
        };
        let mut begun: Vec<(Xid, u64)> = std::thread::scope(|threads| {
            let running: Vec<_> = (0..4).map(|_| threads.spawn(begin_and_commit)).collect();
            running
                .into_iter()
                .flat_map(|thread| thread.join().expect("thread"))
                .collect()
        });
        begun.sort_unstable();
        for pair in begun.windows(2) {
            assert!(pair[0].1 <= pair[1].1, "{pair:?}");
        }
    }

    #[test]
    fn snapshot_excludes_concurrent_writers() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        let reader = m.begin();
        let snap = m.snapshot(reader);
        // Writer is active from reader's perspective → in_progress set.
        assert!(snap.in_progress.contains(&writer));
        // A row written by `writer` with xmin=writer must be invisible.
        assert!(!snap.sees(writer, XID_NONE));
    }

    #[test]
    fn fresh_read_snapshot_sees_latest_committed_hides_active() {
        let m = SnapshotManager::new();
        // A committed writer must be visible to a fresh read snapshot; an
        // xid still active must be hidden. This is the RMW pre-image
        // contract: latest committed, never an uncommitted sibling.
        let committed = m.begin();
        m.commit(committed);
        let active = m.begin();

        let snap = m.fresh_read_snapshot();
        assert!(snap.sees(committed, XID_NONE));
        assert!(!snap.sees(active, XID_NONE));
        assert!(snap.in_progress.contains(&active));
    }

    #[test]
    fn fresh_read_snapshot_refreshes_between_calls() {
        let m = SnapshotManager::new();
        // Value committed *after* a first read must be visible to a second
        // fresh read — proving the snapshot is re-evaluated, not pinned.
        let later = m.begin();
        let first = m.fresh_read_snapshot();
        assert!(!first.sees(later, XID_NONE));
        m.commit(later);
        let second = m.fresh_read_snapshot();
        assert!(second.sees(later, XID_NONE));
    }

    #[test]
    fn committed_rows_become_visible() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        m.commit(writer);
        let reader = m.begin();
        let snap = m.snapshot(reader);
        // Row stamped with writer's xid is now visible (writer < reader & committed).
        assert!(snap.sees(writer, XID_NONE));
    }

    #[test]
    fn rolled_back_writers_stay_hidden() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        m.rollback(writer);
        assert!(m.is_aborted(writer));
        // Future callers skip tuples with xmin == writer by also consulting is_aborted.
    }

    #[test]
    fn a_writer_counts_as_undone_from_the_start_of_its_undo() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        assert!(!m.is_undone(writer));
        m.note_undoing(writer);
        assert!(m.is_undone(writer) && m.is_active(writer));
        m.rollback(writer);
        assert!(m.is_undone(writer) && m.undoing.lock().is_empty());
        let other = m.begin();
        m.commit(other);
        assert!(!m.is_undone(other));
    }

    #[test]
    fn pre_mvcc_rows_always_visible() {
        let m = SnapshotManager::new();
        let reader = m.begin();
        let snap = m.snapshot(reader);
        assert!(snap.sees(XID_NONE, XID_NONE));
    }

    #[test]
    fn deletion_xmax_respected() {
        let m = SnapshotManager::new();
        let creator = m.begin();
        m.commit(creator);
        let deleter = m.begin();
        m.commit(deleter);
        let reader = m.begin();
        let snap = m.snapshot(reader);
        // Reader opens *after* delete → row must be hidden.
        assert!(!snap.sees(creator, deleter));
    }

    #[test]
    fn pin_blocks_prune_of_aborted_xid() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        m.rollback(writer);
        assert!(m.is_aborted(writer));
        m.pin(writer);
        // Even with a high watermark, pinned xid survives prune.
        m.prune_aborted(writer + 1);
        assert!(m.is_aborted(writer));
        m.unpin(writer);
        m.prune_aborted(writer + 1);
        assert!(!m.is_aborted(writer));
    }

    #[test]
    fn pin_is_reference_counted() {
        let m = SnapshotManager::new();
        let x = m.begin();
        m.pin(x);
        m.pin(x);
        assert_eq!(m.pin_count(x), 2);
        m.unpin(x);
        assert_eq!(m.pin_count(x), 1);
        assert!(m.is_pinned(x));
        m.unpin(x);
        assert_eq!(m.pin_count(x), 0);
        assert!(!m.is_pinned(x));
        // Extra unpin is a no-op.
        m.unpin(x);
        assert_eq!(m.pin_count(x), 0);
    }

    #[test]
    fn pin_xid_none_is_noop() {
        let m = SnapshotManager::new();
        m.pin(XID_NONE);
        assert!(!m.is_pinned(XID_NONE));
        assert_eq!(m.pin_count(XID_NONE), 0);
    }

    #[test]
    fn reserved_autocommit_slots_are_not_writers_until_issued() {
        let m = SnapshotManager::new();
        // An autocommit insert reserves a batch and uses one slot of it.
        let insert = m.allocate_committed_xid();
        let quiet = m.fresh_read_snapshot();
        assert!(
            !quiet.in_progress.is_empty(),
            "unissued slots stay hidden from the snapshot"
        );
        assert!(!quiet.in_progress.contains(&insert));
        assert!(
            !m.snapshot_hides_writers(&quiet),
            "slots that wrote nothing must not look like in-flight writers"
        );

        // Issuing a slot after the snapshot was taken is a concurrent writer.
        let later = m.allocate_committed_xid();
        assert!(quiet.in_progress.contains(&later));
        assert!(m.snapshot_hides_writers(&quiet));

        // A transaction in flight when the snapshot is taken always counts,
        // also after it commits: the snapshot still must not see its writes.
        let writer = m.begin();
        let concurrent = m.fresh_read_snapshot();
        assert!(m.snapshot_hides_writers(&concurrent));
        m.commit(writer);
        assert!(m.snapshot_hides_writers(&concurrent));
        assert!(!m.snapshot_hides_writers(&m.fresh_read_snapshot()));
    }

    #[test]
    fn a_snapshot_of_active_transactions_lists_no_reserved_numbers() {
        let m = SnapshotManager::new();
        let insert = m.allocate_committed_xid();
        assert!(!m.fresh_read_snapshot().in_progress.is_empty());
        let quiet = m.fresh_snapshot_of_active();
        assert!(quiet.in_progress.is_empty());
        assert!(quiet.sees(insert, XID_NONE));
        assert!(m.fresh_read_snapshot().in_progress.is_empty());
        // A later insert is newer than the snapshot, so it stays hidden.
        let later = m.allocate_committed_xid();
        assert!(later > quiet.xid);
        assert!(!quiet.sees(later, XID_NONE));

        let writer = m.begin();
        m.allocate_committed_xid();
        let busy = m.fresh_snapshot_of_active();
        assert_eq!(busy.in_progress, HashSet::from([writer]));
        m.commit(writer);
        assert!(m.fresh_snapshot_of_active().in_progress.is_empty());
    }

    #[test]
    fn autocommit_inserts_are_not_real_writers() {
        let m = SnapshotManager::new();
        let _insert = m.allocate_committed_xid();
        let quiet = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers(&quiet));
        assert!(!m.real_writer_began_after(&quiet));

        // Inserts issued after the snapshot, across a pool refill, change
        // nothing: they add rows and remove no index entry.
        for _ in 0..3 * AUTOCOMMIT_POOL_BATCH {
            m.allocate_committed_xid();
        }
        assert!(!m.snapshot_hides_real_writers(&quiet));
        assert!(!m.real_writer_began_after(&quiet));
        assert!(!m.snapshot_hides_real_writers(&m.fresh_read_snapshot()));

        // A transaction in flight when the snapshot is taken is hidden by
        // it, also after it commits.
        let writer = m.begin();
        let concurrent = m.fresh_read_snapshot();
        assert!(m.snapshot_hides_real_writers(&concurrent));
        assert!(!m.real_writer_began_after(&concurrent));
        // One begun later is not in the older snapshot, but began after it.
        assert!(!m.snapshot_hides_real_writers(&quiet));
        assert!(m.real_writer_began_after(&quiet));
        m.commit(writer);
        assert!(m.snapshot_hides_real_writers(&concurrent));
        assert!(m.real_writer_began_after(&quiet));
        let after = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers(&after));
        assert!(!m.real_writer_began_after(&after));
    }

    #[test]
    fn a_writer_of_one_collection_is_not_a_writer_of_another() {
        let m = SnapshotManager::new();
        let quiet = m.fresh_read_snapshot();
        let update = m.begin_in("orders");
        let concurrent = m.fresh_read_snapshot();
        // In flight when the snapshot was taken: hidden from it.
        assert!(m.snapshot_hides_real_writers_of(&concurrent, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&concurrent, "customers"));
        assert!(m.snapshot_hides_real_writers(&concurrent));
        // Begun after the older snapshot.
        assert!(m.real_writer_of_began_after(&quiet, "orders"));
        assert!(!m.real_writer_of_began_after(&quiet, "customers"));
        m.commit(update);
        assert!(m.snapshot_hides_real_writers_of(&concurrent, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&concurrent, "customers"));

        // A transaction that named no collection may change any of them.
        let transaction = m.begin();
        let during = m.fresh_read_snapshot();
        assert!(m.snapshot_hides_real_writers_of(&during, "customers"));
        assert!(m.real_writer_of_began_after(&quiet, "customers"));
        m.commit(transaction);
        let after = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers_of(&after, "orders"));
        assert!(!m.real_writer_of_began_after(&after, "orders"));
    }

    #[test]
    fn waiting_for_writers_of_a_collection_ignores_other_collections() {
        let m = Arc::new(SnapshotManager::new());
        let orders = m.begin_in("orders");
        let short = std::time::Duration::from_millis(5);
        assert!(m.await_real_writers_of("customers", short));
        assert!(!m.await_real_writers_of("orders", short));
        let finisher = {
            let m = Arc::clone(&m);
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(20));
                m.commit(orders);
            })
        };
        assert!(m.await_real_writers_of("orders", std::time::Duration::from_secs(5)));
        finisher.join().expect("finisher");
        let transaction = m.begin();
        assert!(!m.await_real_writers_of("customers", short));
        m.commit(transaction);
    }

    #[test]
    fn a_transaction_is_a_writer_from_its_first_change_of_a_collection() {
        let m = SnapshotManager::new();
        let transaction = m.begin_transaction();
        let before = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers(&before));
        assert!(!m.snapshot_hides_real_writers_of(&before, "orders"));
        assert!(!m.real_writer_of_began_after(&before, "orders"));

        m.will_change(transaction, "orders");
        let number = m.peek_next_xid();
        m.will_change(transaction, "orders");
        assert_eq!(m.peek_next_xid(), number, "one number per collection");
        // Too late for the older snapshot to know it as a hidden writer: it
        // has to look like one that began since.
        assert!(m.real_writer_of_began_after(&before, "orders"));
        assert!(!m.real_writer_of_began_after(&before, "customers"));
        let during = m.fresh_read_snapshot();
        assert!(m.snapshot_hides_real_writers(&during));
        assert!(m.snapshot_hides_real_writers_of(&during, "orders"));
        assert!(!m.real_writer_of_began_after(&during, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&during, "customers"));

        // Neither a long life nor its end makes it forgotten.
        for _ in 0..SCOPED_WRITER_HISTORY {
            let other = m.begin_in("events");
            m.commit(other);
        }
        assert!(m.snapshot_hides_real_writers_of(&during, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&during, "customers"));
        m.commit(transaction);
        assert!(m.snapshot_hides_real_writers_of(&during, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&during, "customers"));
        assert!(!m.snapshot_hides_real_writers(&m.fresh_read_snapshot()));
    }

    #[test]
    fn a_transaction_tells_its_own_changes_from_those_of_others() {
        let m = SnapshotManager::new();
        m.commit(m.begin_in("orders"));
        let earlier = m.begin_transaction();
        m.will_change(earlier, "items");

        let me = m.begin_transaction();
        let snapshot = m.snapshot(me);
        let mut own = HashSet::from([me]);
        let others = |own: &HashSet<Xid>, name| m.others_changed(&snapshot, own, name);
        assert!(!others(&own, "orders"));
        assert!(others(&own, "items"), "changed before and still open");
        m.commit(earlier);
        assert!(others(&own, "items"), "hidden after its end, too");

        // Its own first changes, also those of its savepoints.
        m.will_change(me, "orders");
        let savepoint = m.begin_transaction();
        own.insert(savepoint);
        m.will_change(savepoint, "orders");
        assert!(!others(&own, "orders"));
        // A newer view has the transaction itself among the open ones.
        let now = |own: &HashSet<Xid>, name| m.others_changed(&m.fresh_read_snapshot(), own, name);
        assert!(!now(&own, "orders"));
        assert!(!now(&own, "items"));

        // Somebody else, before and after an own change.
        m.commit(m.begin_in("customers"));
        m.will_change(me, "customers");
        assert!(others(&own, "customers"));
        m.will_change(me, "stock");
        assert!(!others(&own, "stock"));
        m.index_built("stock");
        assert!(others(&own, "stock"));

        // What a savepoint changed before it was undone counts as foreign.
        m.rollback(savepoint);
        own.remove(&savepoint);
        assert!(others(&own, "orders"));
        assert!(!now(&own, "orders"));

        // Autocommit inserts only add entries. A writer without a name counts
        // for every collection, and so does an unknown number.
        assert!(!others(&own, "quiet"));
        m.allocate_committed_xid();
        assert!(!others(&own, "quiet"));
        assert!(others(&HashSet::from([me, 9_999]), "quiet"));
        m.commit(m.begin());
        assert!(others(&own, "quiet"));
    }

    /// The closed rows of "orders" that a snapshot still needs.
    fn closed(m: &SnapshotManager, snapshot: &Snapshot, own: &[Xid]) -> Option<Vec<u64>> {
        let own = own.iter().copied().collect();
        let rows = m.closed_since(snapshot, &own, "orders", 1_000)?;
        Some(rows.into_iter().map(|row| row.id.raw()).collect())
    }

    fn close(m: &SnapshotManager, xid: Xid, rows: std::ops::Range<u64>) {
        let version = |id| ClosedVersion {
            id: EntityId::new(id),
            row: Some(EntityId::new(id + 1_000)),
        };
        let rows: Vec<_> = rows.map(version).collect();
        m.will_close(xid, "orders", rows);
    }

    /// One listed autocommit update of the row version `row`.
    fn update(m: &SnapshotManager, row: u64) {
        let xid = m.begin_listed_in("orders");
        close(m, xid, row..row + 1);
        m.commit(xid);
    }

    #[test]
    fn a_snapshot_finds_the_versions_closed_since() {
        let m = SnapshotManager::new();
        update(&m, 1);
        let before = m.fresh_read_snapshot();
        assert_eq!(closed(&m, &before, &[]), Some(vec![]));

        let open = m.begin_listed_in("orders");
        close(&m, open, 2..4);
        let during = m.fresh_read_snapshot();
        update(&m, 4);
        for _ in 0..2 {
            assert_eq!(closed(&m, &before, &[]), Some(vec![2, 3, 4]));
            assert_eq!(closed(&m, &during, &[]), Some(vec![2, 3, 4]));
            assert_eq!(closed(&m, &during, &[open]), Some(vec![4]));
            m.commit(open);
        }
        assert_eq!(closed(&m, &m.fresh_read_snapshot(), &[]), Some(vec![]));
        let other = m.closed_since(&before, &HashSet::new(), "customers", 1);
        assert_eq!(other, Some(vec![]));
        assert_eq!(m.closed_since(&before, &HashSet::new(), "orders", 2), None);

        // An insert closes nothing. A rolled back writer leaves its entry.
        m.allocate_committed_xid();
        assert_eq!(closed(&m, &before, &[]), Some(vec![2, 3, 4]));
        let undone = m.begin_listed_in("orders");
        close(&m, undone, 5..6);
        m.rollback(undone);
        assert_eq!(closed(&m, &before, &[]), Some(vec![2, 3, 4, 5]));
    }

    #[test]
    fn a_transaction_that_stays_open_keeps_its_entries() {
        let m = SnapshotManager::new();
        let transaction = m.begin_transaction();
        let early = m.fresh_read_snapshot();
        m.will_change_listed(transaction, "orders");
        close(&m, transaction, 1..2);
        for _ in 0..500 {
            update(&m, 7);
        }
        // The snapshot is much newer than the first entry it needs.
        let late = m.fresh_read_snapshot();
        close(&m, transaction, 2..3);
        assert_eq!(closed(&m, &late, &[]), Some(vec![1, 2]));
        assert_eq!(closed(&m, &early, &[]).map(|rows| rows.len()), Some(502));
        m.commit(transaction);
        assert_eq!(closed(&m, &late, &[]), Some(vec![1, 2]));
        assert_eq!(closed(&m, &early, &[]).map(|rows| rows.len()), Some(502));
        assert_eq!(closed(&m, &m.fresh_read_snapshot(), &[]), Some(vec![]));
    }

    #[test]
    fn an_undone_savepoint_is_no_longer_an_own_change() {
        let m = SnapshotManager::new();
        let me = m.begin_transaction();
        let snapshot = m.snapshot(me);
        let savepoint = m.begin_transaction();
        m.will_change_listed(savepoint, "orders");
        close(&m, savepoint, 1..2);
        assert_eq!(closed(&m, &snapshot, &[me, savepoint]), Some(vec![]));
        m.rollback(savepoint);
        assert_eq!(closed(&m, &snapshot, &[me]), Some(vec![1]));
    }

    #[test]
    fn a_writer_that_lists_nothing_makes_the_list_useless() {
        for change in [
            |m: &SnapshotManager| m.commit(m.begin()),
            |m: &SnapshotManager| m.commit(m.begin_in("orders")),
            |m: &SnapshotManager| m.commit(m.begin_cache_coherent_update_in("orders")),
            |m: &SnapshotManager| m.index_built("orders"),
            |m: &SnapshotManager| {
                m.allocate_replayed_xid();
            },
            |m: &SnapshotManager| {
                let transaction = m.begin_transaction();
                m.will_change(transaction, "orders");
                m.commit(transaction);
            },
            // Listed at first, and later not.
            |m: &SnapshotManager| {
                let transaction = m.begin_transaction();
                m.will_change_listed(transaction, "orders");
                m.will_change(transaction, "orders");
                m.will_change_listed(transaction, "orders");
                m.commit(transaction);
            },
        ] {
            let m = SnapshotManager::new();
            let before = m.fresh_read_snapshot();
            change(&m);
            assert_eq!(closed(&m, &before, &[]), None);
        }

        let m = SnapshotManager::new();
        let transaction = m.begin_transaction();
        m.will_change_listed(transaction, "orders");
        let during = m.fresh_read_snapshot();
        m.commit(m.begin_in("customers"));
        assert_eq!(closed(&m, &during, &[]), Some(vec![]));
        m.will_change(transaction, "orders");
        assert_eq!(closed(&m, &during, &[]), None);
        m.commit(transaction);
        assert_eq!(closed(&m, &during, &[]), None);
        assert_eq!(closed(&m, &m.fresh_read_snapshot(), &[]), Some(vec![]));
    }

    #[test]
    fn a_full_list_forgets_nothing_in_silence() {
        let m = SnapshotManager::new();
        let reader = m.begin_transaction();
        let before = m.snapshot(reader);
        let count = CLOSED_ROWS_MAX as u64;
        for row in 0..count {
            update(&m, row);
        }
        let all = |snapshot| m.closed_since(snapshot, &HashSet::from([reader]), "orders", 9_999);
        assert_eq!(all(&before).map(|rows| rows.len()), Some(CLOSED_ROWS_MAX));
        let later = m.fresh_read_snapshot();
        update(&m, count);
        assert_eq!(all(&before), None, "its oldest entry is gone");
        let newest = ClosedVersion {
            id: EntityId::new(count),
            row: Some(EntityId::new(count + 1_000)),
        };
        assert_eq!(all(&later), Some(vec![newest]));

        // With nobody left who needs them, the entries go and the list is short.
        m.commit(reader);
        for row in 0..10 * count {
            update(&m, row);
            let list = m.closed.read()["orders"].read().entries.capacity();
            assert!(list <= CLOSED_ROWS_MAX);
        }
        let quiet = SnapshotManager::new();
        for row in 0..10 * count {
            update(&quiet, row);
        }
        let list = quiet.closed.read()["orders"].read().entries.capacity();
        assert!(list <= 2 * CLOSED_ROWS_FREE, "{list}");
        assert!(quiet.closed.read().get("customers").is_none());
    }

    #[test]
    fn a_change_of_a_whole_table_is_not_listed_row_by_row() {
        let m = SnapshotManager::new();
        let before = m.fresh_read_snapshot();
        let all = m.begin_listed_in("orders");
        close(&m, all, 0..1_000_000);
        let during = m.fresh_read_snapshot();
        m.commit(all);
        assert_eq!(closed(&m, &before, &[]), None);
        assert_eq!(closed(&m, &during, &[]), None);
        let after = m.fresh_read_snapshot();
        update(&m, 1);
        assert_eq!(closed(&m, &after, &[]), Some(vec![1]));
        m.forget_closed("orders");
        assert_eq!(closed(&m, &after, &[]), None);
        assert_eq!(closed(&m, &m.fresh_read_snapshot(), &[]), Some(vec![]));
    }

    #[test]
    fn numbers_from_before_the_start_are_not_of_this_run() {
        let m = SnapshotManager::new();
        m.observe_committed_xid(50);
        assert!(!m.closed_in_this_run(50));
        m.opened();
        assert!(!m.closed_in_this_run(50));
        let xid = m.begin_listed_in("orders");
        assert!(m.closed_in_this_run(xid));
        m.rollback(xid);
        assert!(!m.closed_in_this_run(xid));
        let first = Snapshot {
            xid: 50,
            in_progress: HashSet::new(),
        };
        assert_eq!(closed(&m, &first, &[]), Some(vec![]));
        assert_eq!(closed(&m, &Snapshot { xid: 49, ..first }, &[]), None);
    }

    #[test]
    fn nobody_waits_for_a_transaction_that_stays_open() {
        let m = SnapshotManager::new();
        let transaction = m.begin_transaction();
        m.will_change(transaction, "orders");
        std::thread::sleep(SHORT_TRANSACTION_MAX);
        let started = std::time::Instant::now();
        let wait = std::time::Duration::from_secs(20);
        assert!(!m.await_real_writers_of("orders", wait));
        assert!(m.await_real_writers_of("customers", wait));
        assert!(started.elapsed() < wait / 2);
        m.rollback(transaction);
        assert!(m.await_real_writers_of("orders", wait));
    }

    #[test]
    fn a_forgotten_scope_counts_for_every_collection() {
        let m = SnapshotManager::new();
        let first = m.begin_in("orders");
        let during = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers_of(&during, "customers"));
        for _ in 0..SCOPED_WRITER_HISTORY {
            let later = m.begin_in("orders");
            m.commit(later);
        }
        assert!(
            m.snapshot_hides_real_writers_of(&during, "customers"),
            "a writer whose scope left the history must count everywhere"
        );
        m.commit(first);
    }

    #[test]
    fn a_replayed_change_makes_every_hidden_xid_a_writer() {
        let m = SnapshotManager::new();
        m.allocate_committed_xid();
        let before = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers(&before));
        // A replica replays an update with a pool xid.
        let replayed = m.allocate_replayed_xid();
        assert!(before.in_progress.contains(&replayed));
        assert!(m.snapshot_hides_real_writers(&before));
        assert!(m.real_writer_began_after(&before));
        let after = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers(&after));
        assert!(!m.real_writer_began_after(&after));
    }

    #[test]
    fn a_forgotten_insert_reservation_counts_as_a_writer() {
        let m = SnapshotManager::new();
        m.allocate_committed_xid();
        let old = m.fresh_read_snapshot();
        for _ in 0..(AUTOCOMMIT_POOL_BATCH_HISTORY as u64 + 2) * AUTOCOMMIT_POOL_BATCH {
            m.allocate_committed_xid();
        }
        assert!(
            m.snapshot_hides_real_writers(&old),
            "a reservation that left the history must err towards a writer"
        );
    }

    #[test]
    fn allocate_committed_xid_is_monotonic_and_unique() {
        let m = SnapshotManager::new();
        let mut seen = HashSet::new();
        let mut last = 0u64;
        // Drive at least three pool refills (BATCH=16 → 50 covers it).
        for _ in 0..50 {
            let x = m.allocate_committed_xid();
            assert!(x > last, "xids must be strictly increasing: {x} > {last}");
            assert!(seen.insert(x), "duplicate xid handed out: {x}");
            last = x;
        }
    }

    #[test]
    fn mixed_allocations_preserve_transaction_order_and_reclaim_horizon() {
        let manager = Arc::new(SnapshotManager::new());
        let old = manager.allocate_committed_xid();
        let deletion = manager.begin();
        manager.commit(deletion);
        let next_insert = manager.allocate_committed_xid();
        assert!(
            next_insert > deletion,
            "a later insert cannot reuse an older reserved xid"
        );
        let (snapshot, _retention) = manager.fresh_retained_snapshot();
        assert!(!snapshot.sees(old, deletion));
        assert!(snapshot.sees(next_insert, XID_NONE));
        assert!(
            manager.oldest_required_xid().expect("retained statement") > deletion,
            "unused allocator slots cannot keep already visible deletes resident"
        );
    }

    #[test]
    fn allocate_committed_xid_skips_active_set() {
        let m = SnapshotManager::new();
        let _x = m.allocate_committed_xid();
        // Pool xids must never appear in the active set — they are
        // born committed. `oldest_active_xid` reflects only `begin()`
        // callers (real BEGIN-wrapped transactions).
        assert_eq!(m.oldest_active_xid(), None);
    }

    #[test]
    fn allocate_committed_xid_visible_to_subsequent_snapshots() {
        let m = SnapshotManager::new();
        let writer = m.allocate_committed_xid();
        let reader = m.begin();
        let snap = m.snapshot(reader);
        // Pool xid must be invisible to in_progress/aborted (it's in
        // neither) and visible because writer < reader. This matches
        // the legacy begin()+commit() pair's visibility exactly.
        assert!(!snap.in_progress.contains(&writer));
        assert!(!m.is_aborted(writer));
        assert!(snap.sees(writer, XID_NONE));
    }

    #[test]
    fn allocate_committed_xid_does_not_block_concurrent_begin() {
        // Smoke test: an open BEGIN-wrapped tx coexists with pool
        // allocation; pool xids end up between the begin and commit
        // without being added to `active`.
        let m = SnapshotManager::new();
        let tx = m.begin();
        let auto1 = m.allocate_committed_xid();
        let auto2 = m.allocate_committed_xid();
        m.commit(tx);
        assert!(tx < auto1 && auto1 < auto2);
        // `active` should be empty after commit.
        assert_eq!(m.oldest_active_xid(), None);
    }

    #[test]
    fn oldest_active_is_min_live_xid() {
        let m = SnapshotManager::new();
        let a = m.begin();
        let b = m.begin();
        assert_eq!(m.oldest_active_xid(), Some(a));
        m.commit(a);
        assert_eq!(m.oldest_active_xid(), Some(b));
        m.commit(b);
        assert_eq!(m.oldest_active_xid(), None);
    }

    #[test]
    fn cache_coherent_updates_remain_active_without_hiding_other_writers() {
        let manager = SnapshotManager::new();
        let update = manager.begin_cache_coherent_update();
        assert_eq!(manager.oldest_active_xid(), Some(update));
        assert!(!manager.has_cache_unsafe_active_xids());
        let transaction = manager.begin();
        assert!(manager.has_cache_unsafe_active_xids());
        manager.commit(transaction);
        assert!(!manager.has_cache_unsafe_active_xids());
        manager.rollback(update);
        assert_eq!(manager.oldest_active_xid(), None);
        assert!(!manager.has_cache_unsafe_active_xids());
    }
    #[test]
    fn read_snapshot_excludes_first_future_writer_and_deleter() {
        let manager = SnapshotManager::new();
        let old = manager.begin();
        manager.commit(old);
        let snapshot = manager.fresh_read_snapshot();
        let future = manager.begin();
        manager.commit(future);
        assert!(!snapshot.sees(future, XID_NONE));
        assert!(snapshot.sees(old, future));
        let fresh = manager.fresh_read_snapshot();
        assert!(fresh.sees(future, XID_NONE));
        assert!(!fresh.sees(old, future));
    }

    #[test]
    fn snapshots_hide_autocommit_writers_allocated_after_begin() {
        let manager = SnapshotManager::new();
        let old = manager.allocate_committed_xid();
        let reader = manager.begin();
        let transaction_snapshot = manager.snapshot(reader);
        let statement_snapshot = manager.fresh_read_snapshot();
        let future = manager.allocate_committed_xid();
        assert!(future > reader, "begin retires the older reserved range");
        for snapshot in [transaction_snapshot, statement_snapshot] {
            assert!(snapshot.sees(old, XID_NONE));
            assert!(!snapshot.sees(future, XID_NONE));
            assert!(snapshot.sees(old, future));
        }
        assert!(manager.fresh_read_snapshot().sees(future, XID_NONE));
        manager.rollback(reader);
    }

    #[test]
    fn retiring_unused_slots_preserves_an_older_readers_history() {
        let manager = Arc::new(SnapshotManager::new());
        let old = manager.allocate_committed_xid();
        let (snapshot, retention) = manager.fresh_retained_snapshot();
        let deletion = manager.begin();
        manager.commit(deletion);
        let next_insert = manager.allocate_committed_xid();
        let (_current, _current_retention) = manager.fresh_retained_snapshot();
        assert!(snapshot.sees(old, deletion));
        assert!(!snapshot.sees(next_insert, XID_NONE));
        assert!(manager.oldest_required_xid().expect("old reader retained") <= deletion);
        drop(retention);
        assert!(
            manager
                .oldest_required_xid()
                .expect("current reader retained")
                > deletion
        );
    }

    #[test]
    fn replay_retires_reserved_xids_without_changing_captured_snapshots() {
        let manager = SnapshotManager::new();
        let first = manager.allocate_committed_xid();
        let captured = manager.fresh_read_snapshot();
        let replayed = first + 2;
        manager.observe_committed_xid(replayed);
        assert!(!captured.sees(replayed, XID_NONE));
        assert!(manager.fresh_read_snapshot().sees(replayed, XID_NONE));
        assert!(manager.allocate_committed_xid() > replayed);

        let beyond_pool = manager.peek_next_xid() + 10;
        let captured = manager.fresh_read_snapshot();
        manager.observe_committed_xid(beyond_pool);
        assert!(!captured.sees(beyond_pool, XID_NONE));
        assert!(manager.fresh_read_snapshot().sees(beyond_pool, XID_NONE));
        assert!(manager.allocate_committed_xid() > beyond_pool);
    }

    #[test]
    fn snapshot_manager_isolates_hot_write_and_read_cache_lines() {
        assert_eq!(std::mem::align_of::<SnapshotManager>(), 128);
        let mgr = SnapshotManager::new();
        let next_xid_addr = &mgr.next_xid as *const _ as usize;
        let pool_addr = &mgr.autocommit_pool as *const _ as usize;
        let vis_addr = &mgr.visibility_revision as *const _ as usize;
        let state_addr = &mgr.state as *const _ as usize;
        let cache_addr = &mgr.cached_read_snapshot as *const _ as usize;
        assert_ne!(next_xid_addr / 128, pool_addr / 128);
        assert_ne!(pool_addr / 128, vis_addr / 128);
        assert_ne!(vis_addr / 128, state_addr / 128);
        assert_ne!(next_xid_addr / 128, state_addr / 128);
        assert_ne!(vis_addr / 128, cache_addr / 128);
    }

    #[test]
    fn fresh_read_snapshot_arc_reuses_cached_snapshot_when_idle_and_invalidates_on_write() {
        let mgr = SnapshotManager::new();
        let s1 = mgr.fresh_read_snapshot_arc();
        let s2 = mgr.fresh_read_snapshot_arc();
        assert!(
            Arc::ptr_eq(&s1, &s2),
            "idle readers must reuse the same Arc<Snapshot>"
        );

        // Autocommit pool issuance invalidates cached snapshot immediately.
        let c1 = mgr.allocate_committed_xid();
        let s3 = mgr.fresh_read_snapshot_arc();
        assert!(!Arc::ptr_eq(&s2, &s3));
        assert!(s3.sees(c1, XID_NONE));

        // Active writer bypasses cache via Relaxed pre-check without polluting it.
        let active = mgr.begin();
        let s4 = mgr.fresh_read_snapshot_arc();
        assert!(!Arc::ptr_eq(&s3, &s4));
        assert!(!s4.sees(active, XID_NONE));
        mgr.commit(active);

        let s5 = mgr.fresh_read_snapshot_arc();
        let s6 = mgr.fresh_read_snapshot_arc();
        assert!(Arc::ptr_eq(&s5, &s6));
        assert!(s5.sees(active, XID_NONE));
    }

    #[test]
    fn try_autocommit_point_visible_lock_free_handles_commit_active_and_rollback() {
        let mgr = SnapshotManager::new();
        assert!(mgr.is_idle_for_point_read());

        let c1 = mgr.allocate_committed_xid();
        assert_eq!(mgr.try_autocommit_point_visible(c1, XID_NONE), Some(true));

        let active = mgr.begin();
        assert!(!mgr.is_idle_for_point_read());
        // Older committed row stays visible via lock-free `c1 < min_active_xid`.
        assert_eq!(mgr.try_autocommit_point_visible(c1, XID_NONE), Some(true));
        // Active writer's uncommitted insert is invisible; its uncommitted delete leaves c1 visible.
        assert_eq!(
            mgr.try_autocommit_point_visible(active, XID_NONE),
            Some(false)
        );
        assert_eq!(mgr.try_autocommit_point_visible(c1, active), Some(true));

        // After commit, new row is visible and deleted old row is invisible.
        mgr.commit(active);
        assert!(mgr.is_idle_for_point_read());
        assert_eq!(
            mgr.try_autocommit_point_visible(active, XID_NONE),
            Some(true)
        );
        assert_eq!(mgr.try_autocommit_point_visible(c1, active), Some(false));

        // Rolled-back transaction forces fallback to aborted check (`aborted_count > 0`).
        let aborted = mgr.begin();
        mgr.rollback(aborted);
        assert!(mgr.is_idle_for_point_read());
        assert_eq!(
            mgr.try_autocommit_point_visible(aborted, XID_NONE),
            Some(false)
        );
        assert_eq!(mgr.try_autocommit_point_visible(c1, aborted), Some(true));

        // Pruning aborted restores `aborted_count == 0` lock-free fast path.
        mgr.prune_aborted(aborted + 1);
        assert_eq!(mgr.aborted_count.load(Ordering::Acquire), 0);
        assert_eq!(mgr.try_autocommit_point_visible(c1, XID_NONE), Some(true));
    }

    #[test]
    fn m14_lock_free_is_aborted_is_active_and_unique_key_reservation_transitions() {
        let mgr = SnapshotManager::new();
        let empty_own: HashSet<Xid> = HashSet::new();
        let c1 = mgr.allocate_committed_xid();

        // Clean idle state: zero locks taken via atomic count fast paths.
        assert!(!mgr.is_aborted(c1));
        assert!(!mgr.is_active(c1));
        assert_eq!(mgr.oldest_active_xid(), None);
        assert!(!mgr.has_cache_unsafe_active_xids());
        assert!(mgr.row_reserves_unique_key(c1, XID_NONE, &empty_own));
        assert!(!mgr.row_reserves_unique_key(c1, c1 + 1, &empty_own));

        let snap = mgr.fresh_read_snapshot();
        assert!(mgr.snapshot_covers_count(&snap, 1, c1));

        // Active writer transitions `active_count > 0` and falls back cleanly.
        let active = mgr.begin();
        assert!(mgr.is_active(active));
        assert!(!mgr.is_aborted(active));
        assert_eq!(mgr.oldest_active_xid(), Some(active));
        assert!(mgr.has_cache_unsafe_active_xids());
        assert!(mgr.row_reserves_unique_key(active, XID_NONE, &empty_own));
        assert!(mgr.row_reserves_unique_key(c1, active, &empty_own));
        let mut own = HashSet::new();
        own.insert(active);
        assert!(!mgr.row_reserves_unique_key(c1, active, &own));

        // Rollback publishes `aborted_count > 0` before `active_count` drops to 0.
        mgr.rollback(active);
        assert!(!mgr.is_active(active));
        assert!(mgr.is_aborted(active));
        assert_eq!(mgr.oldest_active_xid(), None);
        assert!(!mgr.has_cache_unsafe_active_xids());
        assert!(!mgr.row_reserves_unique_key(active, XID_NONE, &empty_own));
        assert!(mgr.row_reserves_unique_key(c1, active, &empty_own));
        let snap_after_abort = mgr.fresh_read_snapshot();
        assert!(!mgr.snapshot_covers_count(&snap_after_abort, active, active));

        // Pruning restores `aborted_count == 0` lock-free fast path.
        mgr.prune_aborted(active + 1);
        assert!(!mgr.is_aborted(active));
        assert!(mgr.row_reserves_unique_key(c1, XID_NONE, &empty_own));
    }
}
