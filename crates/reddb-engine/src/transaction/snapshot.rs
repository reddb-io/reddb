mod committed_keys;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::IsolationLevel;
use crate::hlc::{HlcTimestamp, DEFAULT_MAX_CLOCK_OFFSET_MS};
use crate::storage::entity_id::EntityId;

pub(crate) const AUTOCOMMIT_POOL_BATCH: u64 = 16;

pub type Xid = u64;

pub const XID_NONE: Xid = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HlcReadSnapshot {
    pub read_ts: HlcTimestamp,
    pub max_offset_ms: u64,
}

impl HlcReadSnapshot {
    pub const fn new(read_ts: HlcTimestamp, max_offset_ms: u64) -> Self {
        Self {
            read_ts,
            max_offset_ms,
        }
    }
    pub const fn with_default_offset(read_ts: HlcTimestamp) -> Self {
        Self {
            read_ts,
            max_offset_ms: DEFAULT_MAX_CLOCK_OFFSET_MS,
        }
    }
    /// Constructs a closed historical HLC read snapshot with zero uncertainty window,
    /// used when `read_ts <= safe_hlc` (e.g. `AS OF SYSTEM TIME` follower reads).
    pub const fn closed(read_ts: HlcTimestamp) -> Self {
        Self {
            read_ts,
            max_offset_ms: 0,
        }
    }
    #[inline]
    pub const fn uncertainty_upper_bound_ms(self) -> u64 {
        self.read_ts.physical_ms.saturating_add(self.max_offset_ms)
    }
    #[inline]
    pub fn bump_for_uncertainty(&mut self, version_ts: HlcTimestamp) {
        if version_ts > self.read_ts {
            self.read_ts = version_ts;
        }
    }
    #[inline]
    pub fn restarted_at(mut self, version_ts: HlcTimestamp) -> Self {
        self.bump_for_uncertainty(version_ts);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlcVisibilityOutcome {
    Visible,
    Invisible,
    Uncertain { version_ts: HlcTimestamp },
}

impl HlcVisibilityOutcome {
    #[inline]
    pub const fn is_visible(self) -> bool {
        matches!(self, Self::Visible)
    }
    #[inline]
    pub const fn is_uncertain(self) -> bool {
        matches!(self, Self::Uncertain { .. })
    }
}

#[inline]
pub const fn evaluate_hlc_visibility(
    commit_hlc: Option<HlcTimestamp>,
    hlc_snap: &HlcReadSnapshot,
) -> HlcVisibilityOutcome {
    let Some(version_ts) = commit_hlc else {
        return HlcVisibilityOutcome::Visible;
    };
    let is_at_or_before = version_ts.physical_ms < hlc_snap.read_ts.physical_ms
        || (version_ts.physical_ms == hlc_snap.read_ts.physical_ms
            && version_ts.logical <= hlc_snap.read_ts.logical);
    if is_at_or_before {
        return HlcVisibilityOutcome::Visible;
    }
    if version_ts.within_uncertainty(hlc_snap.read_ts, hlc_snap.max_offset_ms) {
        return HlcVisibilityOutcome::Uncertain { version_ts };
    }
    HlcVisibilityOutcome::Invisible
}

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub xid: Xid,
    pub in_progress: HashSet<Xid>,
}

impl Snapshot {
    pub fn sees(&self, xmin: Xid, xmax: Xid) -> bool {
        super::visibility::is_visible(xmin, xmax, self.xid, &self.in_progress, &HashSet::new())
    }
    pub fn sees_with_hlc(
        &self,
        xmin: Xid,
        xmax: Xid,
        commit_hlc: Option<HlcTimestamp>,
        hlc_read: Option<&HlcReadSnapshot>,
    ) -> HlcVisibilityOutcome {
        if !self.sees(xmin, xmax) {
            return HlcVisibilityOutcome::Invisible;
        }
        match hlc_read {
            Some(hlc_snap) => evaluate_hlc_visibility(commit_hlc, hlc_snap),
            None => HlcVisibilityOutcome::Visible,
        }
    }
    pub fn with_hlc_read(self, hlc_read: HlcReadSnapshot) -> HlcSnapshot {
        HlcSnapshot {
            snapshot: self,
            hlc_read: Some(hlc_read),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HlcSnapshot {
    pub snapshot: Snapshot,
    pub hlc_read: Option<HlcReadSnapshot>,
}

impl HlcSnapshot {
    pub fn from_snapshot(snapshot: Snapshot) -> Self {
        Self {
            snapshot,
            hlc_read: None,
        }
    }
    pub fn with_hlc(snapshot: Snapshot, hlc_read: HlcReadSnapshot) -> Self {
        Self {
            snapshot,
            hlc_read: Some(hlc_read),
        }
    }
    pub fn sees(
        &self,
        xmin: Xid,
        xmax: Xid,
        commit_hlc: Option<HlcTimestamp>,
    ) -> HlcVisibilityOutcome {
        self.snapshot
            .sees_with_hlc(xmin, xmax, commit_hlc, self.hlc_read.as_ref())
    }
}

#[derive(Debug, Clone)]
pub struct TxnContext {
    pub xid: Xid,
    pub started_unix_ms: i64,
    pub isolation: IsolationLevel,
    pub read_only: bool,
    pub snapshot: Snapshot,
    pub savepoints: Vec<(String, Xid)>,
    pub released_sub_xids: Vec<Xid>,
}

impl TxnContext {
    pub fn writer_xid(&self) -> Xid {
        self.savepoints.last().map(|(_, x)| *x).unwrap_or(self.xid)
    }
}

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
    autocommit_pool: CachePadded<parking_lot::Mutex<AutocommitPool>>,
    visibility_revision: CachePadded<AtomicU64>,
    state: CachePadded<parking_lot::RwLock<ManagerState>>,
    logged: parking_lot::Mutex<HashSet<Xid>>,
    undoing: parking_lot::Mutex<HashSet<Xid>>,
    last_real_xid: AtomicU64,
    last_unscoped_xid: AtomicU64,
    replays_changes: std::sync::atomic::AtomicBool,
    active_waiters: CachePadded<std::sync::atomic::AtomicUsize>,
    active_count: CachePadded<AtomicU64>,
    active_real_writers: CachePadded<AtomicU64>,
    aborted_count: CachePadded<AtomicU64>,
    min_active_xid: CachePadded<AtomicU64>,
    autocommit_issued: CachePadded<AtomicU64>,
    cached_read_snapshot: CachePadded<parking_lot::RwLock<Option<(u64, u64, Arc<Snapshot>)>>>,
    closed: parking_lot::RwLock<HashMap<Arc<str>, Arc<parking_lot::RwLock<ClosedRows>>>>,
    committed_keys: parking_lot::Mutex<committed_keys::CommittedKeys>,
    opened_at: AtomicU64,
    active_wait_mu: parking_lot::Mutex<u64>,
    active_wait_cv: parking_lot::Condvar,
    xid_time_last_ms: AtomicU64,
    xid_time_ring: parking_lot::Mutex<std::collections::VecDeque<(Xid, u64)>>,
}

const XID_TIME_SAMPLE_INTERVAL_MS: u64 = 250;
const XID_TIME_RING_MAX: usize = 512;

pub type LogicalRowKey = (String, EntityId);

#[derive(Default)]
struct SerializableTxnState {
    read_set: HashSet<LogicalRowKey>,
    vault_reads: HashSet<(String, Option<String>, Option<String>)>,
    incoming_rw: HashSet<Xid>,
    outgoing_rw: HashSet<Xid>,
    committed: bool,
}

#[derive(Default)]
struct AutocommitPool {
    next: Xid,
    end: Xid,
    batches: std::collections::VecDeque<Xid>,
}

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
    contested_predecessors: HashMap<Xid, HashSet<(EntityId, Option<u64>)>>,
    active: BTreeSet<Xid>,
    active_real_writer_count: u64,
    cache_coherent_updates: HashSet<Xid>,
    snapshot_horizons: HashMap<Xid, Xid>,
    statement_horizons: HashMap<Xid, usize>,
    aborted: HashSet<Xid>,
    untracked_visibility_revision: u64,
    pinned: HashMap<Xid, u32>,
    serializable: HashMap<Xid, SerializableTxnState>,
    scopes: std::collections::BTreeMap<Xid, WriterScope>,
    transactions: HashMap<Xid, OpenTransaction>,
    last_scoped: HashMap<Arc<str>, Xid>,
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
    read_only: bool,
}

enum FinishedTransaction {
    ReadOnly,
    ReadWrite { had_changes: bool },
}

struct FirstChange {
    began: Xid,
    previous: Xid,
    listed: bool,
}

#[derive(Default)]
struct ClosedRows {
    entries: std::collections::VecDeque<ClosedRow>,
    dropped: Xid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedVersion {
    pub id: EntityId,
    pub row: Option<EntityId>,
}

struct ClosedRow {
    number: Xid,
    writer: Xid,
    version: ClosedVersion,
}

const CLOSED_ROWS_FREE: usize = 256;

pub const CLOSED_ROWS_MAX: usize = 8192;

impl ClosedRows {
    fn drop_oldest(&mut self, count: usize) {
        if let Some(newest) = self.entries.drain(..count).next_back() {
            self.dropped = newest.number;
        }
    }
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
    fn may_change(&self, xid: Xid, collection: &str) -> bool {
        match self.transactions.get(&xid) {
            Some(transaction) => transaction.changed.contains_key(collection),
            None => self
                .scopes
                .get(&xid)
                .is_none_or(|scope| scope.contains(collection)),
        }
    }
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
    fn finish_transaction(&mut self, xid: Xid) -> Option<FinishedTransaction> {
        let transaction = self.transactions.remove(&xid)?;
        if transaction.read_only {
            return Some(FinishedTransaction::ReadOnly);
        }
        let had_changes = !transaction.changed.is_empty();
        self.remember_scope(xid, WriterScope::Many(transaction.changed));
        Some(FinishedTransaction::ReadWrite { had_changes })
    }
}

const SHORT_TRANSACTION_MAX: std::time::Duration = std::time::Duration::from_millis(150);

const SCOPED_WRITER_HISTORY: usize = 8192;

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
            next_xid: CachePadded::new(AtomicU64::new(1)),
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
            active_real_writers: CachePadded::new(AtomicU64::new(0)),
            aborted_count: CachePadded::new(AtomicU64::new(0)),
            min_active_xid: CachePadded::new(AtomicU64::new(u64::MAX)),
            autocommit_issued: CachePadded::new(AtomicU64::new(0)),
            cached_read_snapshot: CachePadded::new(parking_lot::RwLock::new(None)),
            closed: parking_lot::RwLock::new(HashMap::new()),
            committed_keys: Default::default(),
            opened_at: AtomicU64::new(u64::MAX),
            active_wait_mu: parking_lot::Mutex::new(0),
            active_wait_cv: parking_lot::Condvar::new(),
            xid_time_last_ms: AtomicU64::new(0),
            xid_time_ring: parking_lot::Mutex::new(std::collections::VecDeque::new()),
        }
    }
    #[inline]
    fn sync_fast_visibility_atomics(&self, state: &ManagerState) {
        debug_assert!(
            state.active_real_writer_count <= state.active.len() as u64,
            "invariant: active_real_writer_count cannot exceed active transactions"
        );
        #[cfg(debug_assertions)]
        if state.active.len() <= 32 {
            debug_assert_eq!(
                state.active_real_writer_count as usize,
                state
                    .active
                    .iter()
                    .filter(|xid| state.may_have_changed(**xid))
                    .count(),
                "invariant: active_real_writer_count matches active real writers"
            );
        }
        let min_active = state.active.first().copied().unwrap_or(u64::MAX);
        self.aborted_count
            .store(state.aborted.len() as u64, Ordering::SeqCst);
        self.min_active_xid.store(min_active, Ordering::SeqCst);
        self.active_count
            .store(state.active.len() as u64, Ordering::SeqCst);
        self.active_real_writers
            .store(state.active_real_writer_count, Ordering::SeqCst);
    }
    #[inline]
    fn notify_active_waiters(&self) {
        if self.active_waiters.load(Ordering::Acquire) > 0 {
            let mut seq = self.active_wait_mu.lock();
            *seq = seq.wrapping_add(1);
            self.active_wait_cv.notify_all();
        }
    }
    pub fn begin(&self) -> Xid {
        self.begin_inner(false, None)
    }
    #[doc(hidden)]
    pub fn begin_cache_coherent_update(&self) -> Xid {
        self.begin_inner(true, None)
    }
    pub fn begin_in(&self, collection: &str) -> Xid {
        self.begin_inner(false, Some((collection, false)))
    }
    #[doc(hidden)]
    pub fn begin_cache_coherent_update_in(&self, collection: &str) -> Xid {
        self.begin_inner(true, Some((collection, false)))
    }
    pub fn begin_listed_in(&self, collection: &str) -> Xid {
        self.begin_inner(false, Some((collection, true)))
    }
    #[doc(hidden)]
    pub fn begin_cache_coherent_listed_in(&self, collection: &str) -> Xid {
        self.begin_inner(true, Some((collection, true)))
    }
    pub fn begin_transaction(&self) -> Xid {
        let mut state = self.state.write();
        let mut pool = self.autocommit_pool.lock();
        pool.next = pool.end;
        let xid = self.next_xid.fetch_add(1, Ordering::Relaxed);
        state.transactions.insert(
            xid,
            OpenTransaction {
                since: std::time::Instant::now(),
                changed: HashMap::new(),
                read_only: false,
            },
        );
        state.active.insert(xid);
        self.sync_fast_visibility_atomics(&state);
        self.visibility_revision.fetch_add(1, Ordering::Release);
        xid
    }
    pub fn begin_read_only_transaction(&self) -> (Xid, Snapshot) {
        let mut state = self.state.write();
        let mut pool = self.autocommit_pool.lock();
        if pool.next < pool.end {
            pool.next = pool.end;
            self.autocommit_issued.fetch_add(1, Ordering::Release);
        }
        let xid = self.next_xid.fetch_add(1, Ordering::Relaxed);
        state.transactions.insert(
            xid,
            OpenTransaction {
                since: std::time::Instant::now(),
                changed: HashMap::new(),
                read_only: true,
            },
        );
        let in_progress: HashSet<Xid> = state.active.iter().copied().collect();
        let horizon = in_progress.iter().copied().fold(xid, Xid::min);
        state.snapshot_horizons.insert(xid, horizon);
        (xid, Snapshot { xid, in_progress })
    }
    pub fn will_change(&self, xid: Xid, collection: &str) {
        self.will_change_inner(xid, collection, false);
    }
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
            first.listed = false;
            let began = first.began;
            state.note_unlisted(&name, began);
            return;
        }
        let began = self.next_xid.fetch_add(1, Ordering::Relaxed);
        self.last_real_xid.fetch_max(began, Ordering::Release);
        let previous = state.last_scoped.insert(Arc::clone(&name), began);
        if !listed {
            state.note_unlisted(&name, began);
        }
        let mut became_real_writer = false;
        if let Some(transaction) = state.transactions.get_mut(&xid) {
            assert!(
                !transaction.read_only,
                "invariant: read-only transaction must not mutate collections"
            );
            let was_clean = transaction.changed.is_empty();
            let first = FirstChange {
                began,
                previous: previous.unwrap_or(0),
                listed,
            };
            transaction.changed.insert(name, first);
            if was_clean && state.active.contains(&xid) {
                became_real_writer = true;
            }
        }
        if became_real_writer {
            state.active_real_writer_count = state
                .active_real_writer_count
                .checked_add(1)
                .expect("invariant: active_real_writer_count overflow");
            debug_assert!(
                state.active_real_writer_count <= state.active.len() as u64,
                "invariant: active_real_writer_count cannot exceed active transactions"
            );
            #[cfg(debug_assertions)]
            if state.active.len() <= 32 {
                debug_assert_eq!(
                    state.active_real_writer_count as usize,
                    state
                        .active
                        .iter()
                        .filter(|active_xid| state.may_have_changed(**active_xid))
                        .count(),
                    "invariant: active_real_writer_count matches active real writers"
                );
            }
            self.active_real_writers
                .store(state.active_real_writer_count, Ordering::SeqCst);
        }
        self.visibility_revision.fetch_add(1, Ordering::Release);
    }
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
    pub fn forget_closed(&self, collection: &str) {
        if let Some(list) = self.closed.read().get(collection) {
            let mut list = list.write();
            list.entries = Default::default();
            list.dropped = self.next_xid.load(Ordering::Relaxed);
        }
    }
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
    pub fn closed_by_others_since(
        &self,
        snapshot: &Snapshot,
        own: &HashSet<Xid>,
        collection: &str,
        max: usize,
    ) -> Option<Vec<(Xid, ClosedVersion)>> {
        let opened_at = self.opened_at.load(Ordering::Acquire);
        if self.replays_changes.load(Ordering::Acquire)
            || (opened_at != u64::MAX && snapshot.xid.saturating_add(1) < opened_at)
        {
            return None;
        }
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
    pub fn opened(&self) {
        self.opened_at
            .store(self.next_xid.load(Ordering::Relaxed), Ordering::Release);
    }
    pub fn closed_in_this_run(&self, xmax: Xid) -> bool {
        xmax >= self.opened_at.load(Ordering::Acquire) && !self.is_aborted(xmax)
    }
    pub fn counts_as_writer_of(&self, xid: Xid, collection: &str) -> bool {
        self.state.read().may_change(xid, collection)
    }
    fn begin_inner(&self, cache_coherent: bool, scope: Option<(&str, bool)>) -> Xid {
        let mut state = self.state.write();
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
        state.active_real_writer_count = state
            .active_real_writer_count
            .checked_add(1)
            .expect("invariant: active_real_writer_count overflow");
        if cache_coherent {
            state.cache_coherent_updates.insert(xid);
        }
        self.sync_fast_visibility_atomics(&state);
        self.visibility_revision.fetch_add(1, Ordering::Release);
        xid
    }
    pub fn fresh_read_snapshot(&self) -> Snapshot {
        if self.active_count.load(Ordering::Relaxed) == 0 {
            let snap = self.fresh_read_snapshot_arc();
            return (*snap).clone();
        }
        let state = self.state.read();
        self.fresh_read_snapshot_locked(&state)
    }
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
    pub fn fresh_snapshot_of_active(&self) -> Snapshot {
        let state = self.state.read();
        let mut pool = self.autocommit_pool.lock();
        pool.next = pool.end;
        self.autocommit_issued.fetch_add(1, Ordering::Release);
        Snapshot {
            xid: self.next_xid.load(Ordering::Relaxed).saturating_sub(1),
            in_progress: state.active.iter().copied().collect(),
        }
    }
    fn fresh_read_snapshot_locked(&self, state: &ManagerState) -> Snapshot {
        let pool = self.autocommit_pool.lock();
        let xid = self.next_xid.load(Ordering::Relaxed).saturating_sub(1);
        let mut in_progress: HashSet<Xid> = state.active.iter().copied().collect();
        in_progress.extend(pool.next..pool.end);
        Snapshot { xid, in_progress }
    }
    pub fn snapshot_hides_writers(&self, snapshot: &Snapshot) -> bool {
        let pool = self.autocommit_pool.lock();
        snapshot
            .in_progress
            .iter()
            .any(|xid| !(pool.next..pool.end).contains(xid))
    }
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
    pub fn real_writer_began_after(&self, snapshot: &Snapshot) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            let current = self.fresh_read_snapshot();
            return self.oldest_active_xid().is_some()
                || snapshot.xid != current.xid
                || snapshot.in_progress != current.in_progress;
        }
        self.last_real_xid.load(Ordering::Acquire) > snapshot.xid
    }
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
    pub fn await_real_writers_of(&self, collection: &str, wait: std::time::Duration) -> bool {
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
    pub fn await_finished(&self, xid: Xid, wait: std::time::Duration) -> bool {
        self.await_writers(wait, || self.is_active(xid).then_some(false))
    }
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
        if snapshot.in_progress.iter().any(|xid| !own.contains(xid)) {
            let pool = self.autocommit_pool.lock();
            if snapshot.in_progress.iter().any(|xid| {
                !own.contains(xid) && !pool.reserved(*xid) && state.may_change(*xid, collection)
            }) {
                return true;
            }
        }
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
    pub fn others_changed_one(&self, snapshot: &Snapshot, own_xid: Xid, collection: &str) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            return true;
        }
        let state = self.state.read();
        if self.last_unscoped_xid.load(Ordering::Acquire) > snapshot.xid
            || !state.transactions.contains_key(&own_xid)
        {
            return true;
        }
        if snapshot.in_progress.iter().any(|&xid| xid != own_xid) {
            let pool = self.autocommit_pool.lock();
            if snapshot.in_progress.iter().any(|&xid| {
                xid != own_xid && !pool.reserved(xid) && state.may_change(xid, collection)
            }) {
                return true;
            }
        }
        let mut newest = state.last_scoped.get(collection).copied().unwrap_or(0);
        while newest > snapshot.xid {
            let first_change = state
                .transactions
                .get(&own_xid)
                .and_then(|tx| tx.changed.get(collection))
                .filter(|first| first.began == newest);
            match first_change {
                Some(first) => newest = first.previous,
                None => return true,
            }
        }
        false
    }
    pub fn index_built(&self, collection: &str) {
        let xid = self.begin_in(collection);
        self.commit(xid);
    }
    pub fn allocate_replayed_xid(&self) -> Xid {
        self.replays_changes.store(true, Ordering::Release);
        self.allocate_committed_xid()
    }
    pub fn replays_changes(&self) -> bool {
        self.replays_changes.load(Ordering::Acquire)
    }
    pub fn fresh_retained_snapshot(self: &Arc<Self>) -> (Snapshot, SnapshotRetentionGuard) {
        let mut state = self.state.write();
        let snapshot = self.fresh_read_snapshot_locked(&state);
        let guard = self.retain_snapshot_locked(&snapshot, &mut state);
        (snapshot, guard)
    }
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
    pub fn snapshot(&self, xid: Xid) -> Snapshot {
        let mut state = self.state.write();
        let pool = self.autocommit_pool.lock();
        let mut in_progress: HashSet<Xid> =
            state.active.iter().copied().filter(|&x| x != xid).collect();
        in_progress.extend(pool.next..pool.end);
        if state.active.contains(&xid) || state.transactions.contains_key(&xid) {
            let horizon = in_progress.iter().copied().fold(xid, Xid::min);
            state
                .snapshot_horizons
                .entry(xid)
                .and_modify(|previous| *previous = (*previous).min(horizon))
                .or_insert(horizon);
        }
        Snapshot { xid, in_progress }
    }
    pub fn commit(&self, xid: Xid) {
        let mut state = self.state.write();
        self.logged.lock().remove(&xid);
        state.contested_predecessors.remove(&xid);
        let was_active = state.active.remove(&xid);
        let was_real_writer = match state.finish_transaction(xid) {
            Some(FinishedTransaction::ReadOnly) => false,
            Some(FinishedTransaction::ReadWrite { had_changes }) => was_active && had_changes,
            None => was_active,
        };
        if was_real_writer {
            state.active_real_writer_count = state
                .active_real_writer_count
                .checked_sub(1)
                .expect("invariant: active_real_writer_count underflow on commit");
        }
        state.cache_coherent_updates.remove(&xid);
        state.snapshot_horizons.remove(&xid);
        let was_aborted = state.aborted.remove(&xid);
        if was_active || was_aborted {
            self.sync_fast_visibility_atomics(&state);
            self.visibility_revision.fetch_add(1, Ordering::Release);
        }
        if let Some(ssi) = state.serializable.get_mut(&xid) {
            ssi.committed = true;
        }
        Self::prune_serializable_state(&mut state);
        drop(state);
        self.maybe_sample_xid_timestamp(xid);
        if was_active {
            self.notify_active_waiters();
        }
    }
    pub fn allocate_committed_xid(&self) -> Xid {
        let xid = {
            let mut pool = self.autocommit_pool.lock();
            if pool.next >= pool.end {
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
        };
        self.maybe_sample_xid_timestamp(xid);
        xid
    }
    #[inline]
    fn maybe_sample_xid_timestamp(&self, xid: Xid) {
        if xid == XID_NONE {
            return;
        }
        let now_ms = u64::try_from(crate::clock::current_unix_ms()).unwrap_or(0);
        if now_ms == 0 {
            return;
        }
        let last = self.xid_time_last_ms.load(Ordering::Relaxed);
        if last == 0 || now_ms >= last.saturating_add(XID_TIME_SAMPLE_INTERVAL_MS) {
            self.record_xid_timestamp(xid, now_ms);
        }
    }
    pub fn record_xid_timestamp(&self, xid: Xid, epoch_ms: u64) {
        if xid == XID_NONE || epoch_ms == 0 {
            return;
        }
        let mut ring = self.xid_time_ring.lock();
        if let Some(&(prev_xid, prev_ms)) = ring.back() {
            if epoch_ms <= prev_ms {
                if xid < prev_xid {
                    if let Some(last) = ring.back_mut() {
                        last.0 = xid;
                    }
                }
                return;
            }
        }
        if ring.len() >= XID_TIME_RING_MAX {
            ring.pop_front();
        }
        ring.push_back((xid, epoch_ms));
        self.xid_time_last_ms.store(epoch_ms, Ordering::Relaxed);
    }
    /// Returns the lowest XID whose versions must still be retained for a time-based
    /// follower-read retention window `[now_ms - retention_ms, now_ms]`, or `None` if all
    /// sampled XIDs are strictly older than the retention window.
    pub fn xid_floor_for_retention_ms(&self, now_ms: u64, retention_ms: u64) -> Option<Xid> {
        if retention_ms == 0 {
            return None;
        }
        let floor_ms = now_ms.saturating_sub(retention_ms);
        let ring = self.xid_time_ring.lock();
        ring.iter()
            .find(|&&(_, ts_ms)| ts_ms.saturating_add(XID_TIME_SAMPLE_INTERVAL_MS) >= floor_ms)
            .map(|&(xid, _)| xid)
    }
    pub fn rollback(&self, xid: Xid) {
        let mut state = self.state.write();
        self.logged.lock().remove(&xid);
        state.contested_predecessors.remove(&xid);
        state.snapshot_horizons.remove(&xid);
        let was_active = state.active.remove(&xid);
        let (was_read_only, was_real_writer) = match state.finish_transaction(xid) {
            Some(FinishedTransaction::ReadOnly) => (true, false),
            Some(FinishedTransaction::ReadWrite { had_changes }) => {
                (false, was_active && had_changes)
            }
            None => (false, was_active),
        };
        if was_real_writer {
            state.active_real_writer_count = state
                .active_real_writer_count
                .checked_sub(1)
                .expect("invariant: active_real_writer_count underflow on rollback");
        }
        state.cache_coherent_updates.remove(&xid);
        self.undoing.lock().remove(&xid);
        if !was_read_only {
            let newly_aborted = state.aborted.insert(xid);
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
        }
        state.serializable.remove(&xid);
        for ssi in state.serializable.values_mut() {
            ssi.incoming_rw.remove(&xid);
            ssi.outgoing_rw.remove(&xid);
        }
        Self::prune_serializable_state(&mut state);
        drop(state);
        if was_active {
            self.notify_active_waiters();
        }
    }
    pub fn begin_serializable(&self, xid: Xid) {
        self.state.write().serializable.entry(xid).or_default();
    }
    pub fn record_serializable_read(&self, reader: Xid, collection: &str, logical_id: EntityId) {
        let mut state = self.state.write();
        if let Some(ssi) = state.serializable.get_mut(&reader) {
            ssi.read_set.insert((collection.to_string(), logical_id));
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
            ssi.vault_reads.insert((
                collection.into(),
                tenant.map(str::to_owned),
                key.map(str::to_owned),
            ));
        }
    }
    pub fn serializable_vault_commit_would_be_dangerous(
        &self,
        writer: Xid,
        write_set: &HashSet<(String, Option<String>, String)>,
    ) -> bool {
        let mut state = self.state.write();
        if !state.serializable.contains_key(&writer) {
            return false;
        }
        let readers = state
            .serializable
            .iter()
            .filter_map(|(&reader, ssi)| {
                (reader != writer
                    && ssi.vault_reads.iter().any(|(collection, tenant, key)| {
                        write_set
                            .iter()
                            .any(|(written_collection, written_tenant, written_key)| {
                                collection == written_collection
                                    && tenant == written_tenant
                                    && key.as_ref().is_none_or(|key| key == written_key)
                            })
                    }))
                .then_some(reader)
            })
            .collect();
        Self::serializable_readers_would_be_dangerous(&mut state, writer, readers)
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
        if !state.serializable.contains_key(&writer) {
            return false;
        }
        let readers: Vec<Xid> = state
            .serializable
            .iter()
            .filter_map(|(&reader, ssi)| {
                if reader != writer && !ssi.read_set.is_disjoint(write_set) {
                    Some(reader)
                } else {
                    None
                }
            })
            .collect();
        Self::serializable_readers_would_be_dangerous(&mut state, writer, readers)
    }
    fn serializable_readers_would_be_dangerous(
        state: &mut ManagerState,
        writer: Xid,
        readers: Vec<Xid>,
    ) -> bool {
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
        let has_outgoing_to_committed = writer_state
            .outgoing_rw
            .iter()
            .any(|xid| state.serializable.get(xid).is_some_and(|ssi| ssi.committed));
        has_incoming && has_outgoing_to_committed
    }
    fn prune_serializable_state(state: &mut ManagerState) {
        if state.active.is_empty() && state.transactions.is_empty() {
            state.serializable.clear();
        }
    }
    pub fn snapshot_covers_count(&self, snapshot: &Snapshot, min: Xid, max: Xid) -> bool {
        let affects_count = |xid: &Xid| (min..=max).contains(xid);
        max <= snapshot.xid
            && !snapshot.in_progress.iter().any(affects_count)
            && (self.aborted_count.load(Ordering::Acquire) == 0
                || !self.state.read().aborted.iter().any(affects_count))
    }
    #[inline]
    pub fn has_aborted_xids(&self) -> bool {
        self.aborted_count.load(Ordering::Acquire) != 0
    }
    #[inline]
    pub fn is_aborted(&self, xid: Xid) -> bool {
        if self.aborted_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.state.read().aborted.contains(&xid)
    }
    pub fn note_undoing(&self, xid: Xid) {
        if self.is_active(xid) {
            self.undoing.lock().insert(xid);
            self.logged.lock().remove(&xid);
        }
    }
    pub fn is_undone(&self, xid: Xid) -> bool {
        self.undoing.lock().contains(&xid) || self.is_aborted(xid)
    }
    pub fn note_logged(&self, xid: Xid) {
        self.logged.lock().insert(xid);
    }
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
    #[inline]
    pub fn is_active(&self, xid: Xid) -> bool {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.state.read().active.contains(&xid)
    }
    pub fn try_autocommit_point_visible(&self, xmin: Xid, xmax: Xid) -> Option<bool> {
        if self.replays_changes.load(Ordering::Acquire) {
            return None;
        }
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
    pub fn is_idle_for_point_read(&self) -> bool {
        !self.replays_changes.load(Ordering::Acquire)
            && self.active_count.load(Ordering::Acquire) == 0
    }
    pub fn has_active_real_writers_of(&self, collection: &str) -> bool {
        if self.replays_changes.load(Ordering::Acquire) {
            return true;
        }
        if self.active_real_writers.load(Ordering::Acquire) == 0 {
            return false;
        }
        let state = self.state.read();
        state
            .active
            .iter()
            .any(|xid| state.may_change(*xid, collection))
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
    pub fn row_reserves_unique_key(&self, xmin: Xid, xmax: Xid, own_xids: &HashSet<Xid>) -> bool {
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
    pub fn oldest_active_xid(&self) -> Option<Xid> {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.state.read().active.first().copied()
    }
    #[doc(hidden)]
    pub fn has_cache_unsafe_active_xids(&self) -> bool {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        let state = self.state.read();
        state.active.len() != state.cache_coherent_updates.len()
    }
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
    pub fn oldest_pinned_xid(&self) -> Option<Xid> {
        self.state.read().pinned.keys().copied().min()
    }
    pub fn peek_next_xid(&self) -> Xid {
        self.next_xid.load(Ordering::Relaxed)
    }
    pub fn observe_committed_xid(&self, xid: Xid) {
        if xid == XID_NONE {
            return;
        }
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
        self.autocommit_issued.fetch_add(1, Ordering::Release);
    }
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
    pub fn pin(&self, xid: Xid) {
        if xid == XID_NONE {
            return;
        }
        let mut state = self.state.write();
        *state.pinned.entry(xid).or_insert(0) += 1;
    }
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
    pub fn is_pinned(&self, xid: Xid) -> bool {
        self.state.read().pinned.contains_key(&xid)
    }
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
    fn snapshot_excludes_concurrent_writers() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        let reader = m.begin();
        let snap = m.snapshot(reader);
        assert!(snap.in_progress.contains(&writer));
        assert!(!snap.sees(writer, XID_NONE));
    }
    #[test]
    fn fresh_read_snapshot_sees_latest_committed_hides_active() {
        let m = SnapshotManager::new();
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
        assert!(snap.sees(writer, XID_NONE));
    }
    #[test]
    fn rolled_back_writers_stay_hidden() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        m.rollback(writer);
        assert!(m.is_aborted(writer));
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
        assert!(!snap.sees(creator, deleter));
    }
    #[test]
    fn pin_blocks_prune_of_aborted_xid() {
        let m = SnapshotManager::new();
        let writer = m.begin();
        m.rollback(writer);
        assert!(m.is_aborted(writer));
        m.pin(writer);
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
        let insert = m.allocate_committed_xid();
        let quiet = m.fresh_read_snapshot();
        assert!(!quiet.in_progress.is_empty());
        assert!(!quiet.in_progress.contains(&insert));
        assert!(!m.snapshot_hides_writers(&quiet));
        let later = m.allocate_committed_xid();
        assert!(quiet.in_progress.contains(&later));
        assert!(m.snapshot_hides_writers(&quiet));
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
        for _ in 0..3 * AUTOCOMMIT_POOL_BATCH {
            m.allocate_committed_xid();
        }
        assert!(!m.snapshot_hides_real_writers(&quiet));
        assert!(!m.real_writer_began_after(&quiet));
        assert!(!m.snapshot_hides_real_writers(&m.fresh_read_snapshot()));
        let writer = m.begin();
        let concurrent = m.fresh_read_snapshot();
        assert!(m.snapshot_hides_real_writers(&concurrent));
        assert!(!m.real_writer_began_after(&concurrent));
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
        assert!(m.snapshot_hides_real_writers_of(&concurrent, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&concurrent, "customers"));
        assert!(m.snapshot_hides_real_writers(&concurrent));
        assert!(m.real_writer_of_began_after(&quiet, "orders"));
        assert!(!m.real_writer_of_began_after(&quiet, "customers"));
        m.commit(update);
        assert!(m.snapshot_hides_real_writers_of(&concurrent, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&concurrent, "customers"));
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
        finisher.join().expect("");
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
        assert_eq!(m.peek_next_xid(), number);
        assert!(m.real_writer_of_began_after(&before, "orders"));
        assert!(!m.real_writer_of_began_after(&before, "customers"));
        let during = m.fresh_read_snapshot();
        assert!(m.snapshot_hides_real_writers(&during));
        assert!(m.snapshot_hides_real_writers_of(&during, "orders"));
        assert!(!m.real_writer_of_began_after(&during, "orders"));
        assert!(!m.snapshot_hides_real_writers_of(&during, "customers"));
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
        assert!(others(&own, "items"));
        m.commit(earlier);
        assert!(others(&own, "items"));
        m.will_change(me, "orders");
        let savepoint = m.begin_transaction();
        own.insert(savepoint);
        m.will_change(savepoint, "orders");
        assert!(!others(&own, "orders"));
        let now = |own: &HashSet<Xid>, name| m.others_changed(&m.fresh_read_snapshot(), own, name);
        assert!(!now(&own, "orders"));
        assert!(!now(&own, "items"));
        m.commit(m.begin_in("customers"));
        m.will_change(me, "customers");
        assert!(others(&own, "customers"));
        m.will_change(me, "stock");
        assert!(!others(&own, "stock"));
        m.index_built("stock");
        assert!(others(&own, "stock"));
        m.rollback(savepoint);
        own.remove(&savepoint);
        assert!(others(&own, "orders"));
        assert!(!now(&own, "orders"));
        assert!(!others(&own, "quiet"));
        m.allocate_committed_xid();
        assert!(!others(&own, "quiet"));
        assert!(others(&HashSet::from([me, 9_999]), "quiet"));
        m.commit(m.begin());
        assert!(others(&own, "quiet"));
    }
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
        assert_eq!(all(&before), None);
        let newest = ClosedVersion {
            id: EntityId::new(count),
            row: Some(EntityId::new(count + 1_000)),
        };
        assert_eq!(all(&later), Some(vec![newest]));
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
        assert!(list <= 2 * CLOSED_ROWS_FREE);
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
        assert!(m.snapshot_hides_real_writers_of(&during, "customers"));
        m.commit(first);
    }
    #[test]
    fn a_replayed_change_makes_every_hidden_xid_a_writer() {
        let m = SnapshotManager::new();
        m.allocate_committed_xid();
        let before = m.fresh_read_snapshot();
        assert!(!m.snapshot_hides_real_writers(&before));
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
        assert!(m.snapshot_hides_real_writers(&old));
    }
    #[test]
    fn allocate_committed_xid_is_monotonic_and_unique() {
        let m = SnapshotManager::new();
        let mut seen = HashSet::new();
        let mut last = 0u64;
        for _ in 0..50 {
            let x = m.allocate_committed_xid();
            assert!(x > last);
            assert!(seen.insert(x));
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
        assert!(next_insert > deletion);
        let (snapshot, _retention) = manager.fresh_retained_snapshot();
        assert!(!snapshot.sees(old, deletion));
        assert!(snapshot.sees(next_insert, XID_NONE));
        assert!(manager.oldest_required_xid().expect("") > deletion);
    }
    #[test]
    fn allocate_committed_xid_skips_active_set() {
        let m = SnapshotManager::new();
        let _x = m.allocate_committed_xid();
        assert_eq!(m.oldest_active_xid(), None);
    }
    #[test]
    fn allocate_committed_xid_visible_to_subsequent_snapshots() {
        let m = SnapshotManager::new();
        let writer = m.allocate_committed_xid();
        let reader = m.begin();
        let snap = m.snapshot(reader);
        assert!(!snap.in_progress.contains(&writer));
        assert!(!m.is_aborted(writer));
        assert!(snap.sees(writer, XID_NONE));
    }
    #[test]
    fn allocate_committed_xid_does_not_block_concurrent_begin() {
        let m = SnapshotManager::new();
        let tx = m.begin();
        let auto1 = m.allocate_committed_xid();
        let auto2 = m.allocate_committed_xid();
        m.commit(tx);
        assert!(tx < auto1 && auto1 < auto2);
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
        assert!(future > reader);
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
        assert!(manager.oldest_required_xid().expect("") <= deletion);
        drop(retention);
        assert!(manager.oldest_required_xid().expect("") > deletion);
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
        assert!(Arc::ptr_eq(&s1, &s2));
        let c1 = mgr.allocate_committed_xid();
        let s3 = mgr.fresh_read_snapshot_arc();
        assert!(!Arc::ptr_eq(&s2, &s3));
        assert!(s3.sees(c1, XID_NONE));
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
        assert_eq!(mgr.try_autocommit_point_visible(c1, XID_NONE), Some(true));
        assert_eq!(
            mgr.try_autocommit_point_visible(active, XID_NONE),
            Some(false)
        );
        assert_eq!(mgr.try_autocommit_point_visible(c1, active), Some(true));
        mgr.commit(active);
        assert!(mgr.is_idle_for_point_read());
        assert_eq!(
            mgr.try_autocommit_point_visible(active, XID_NONE),
            Some(true)
        );
        assert_eq!(mgr.try_autocommit_point_visible(c1, active), Some(false));
        let aborted = mgr.begin();
        mgr.rollback(aborted);
        assert!(mgr.is_idle_for_point_read());
        assert_eq!(
            mgr.try_autocommit_point_visible(aborted, XID_NONE),
            Some(false)
        );
        assert_eq!(mgr.try_autocommit_point_visible(c1, aborted), Some(true));
        mgr.prune_aborted(aborted + 1);
        assert_eq!(mgr.aborted_count.load(Ordering::Acquire), 0);
        assert_eq!(mgr.try_autocommit_point_visible(c1, XID_NONE), Some(true));
    }
    #[test]
    fn m14_lock_free_is_aborted_is_active_and_unique_key_reservation_transitions() {
        let mgr = SnapshotManager::new();
        let empty_own: HashSet<Xid> = HashSet::new();
        let c1 = mgr.allocate_committed_xid();
        assert!(!mgr.is_aborted(c1));
        assert!(!mgr.is_active(c1));
        assert_eq!(mgr.oldest_active_xid(), None);
        assert!(!mgr.has_cache_unsafe_active_xids());
        assert!(mgr.row_reserves_unique_key(c1, XID_NONE, &empty_own));
        assert!(!mgr.row_reserves_unique_key(c1, c1 + 1, &empty_own));
        let snap = mgr.fresh_read_snapshot();
        assert!(mgr.snapshot_covers_count(&snap, 1, c1));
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
        mgr.rollback(active);
        assert!(!mgr.is_active(active));
        assert!(mgr.is_aborted(active));
        assert_eq!(mgr.oldest_active_xid(), None);
        assert!(!mgr.has_cache_unsafe_active_xids());
        assert!(!mgr.row_reserves_unique_key(active, XID_NONE, &empty_own));
        assert!(mgr.row_reserves_unique_key(c1, active, &empty_own));
        let snap_after_abort = mgr.fresh_read_snapshot();
        assert!(!mgr.snapshot_covers_count(&snap_after_abort, active, active));
        mgr.prune_aborted(active + 1);
        assert!(!mgr.is_aborted(active));
        assert!(mgr.row_reserves_unique_key(c1, XID_NONE, &empty_own));
    }
    #[test]
    fn hlc_visibility_handles_before_within_uncertainty_beyond_restart_and_legacy() {
        let read_ts = HlcTimestamp::new(10_000, 5);
        let hlc_snap = HlcReadSnapshot::new(read_ts, 500);
        assert_eq!(hlc_snap.uncertainty_upper_bound_ms(), 10_500);

        // Before and equal to read_ts -> Visible.
        assert_eq!(
            evaluate_hlc_visibility(Some(HlcTimestamp::new(9_999, 99)), &hlc_snap),
            HlcVisibilityOutcome::Visible
        );
        assert_eq!(
            evaluate_hlc_visibility(Some(read_ts), &hlc_snap),
            HlcVisibilityOutcome::Visible
        );

        // Strictly inside (read_ts, read_ts + max_offset_ms] -> Uncertain { version_ts }.
        let inside_logical = HlcTimestamp::new(10_000, 6);
        assert_eq!(
            evaluate_hlc_visibility(Some(inside_logical), &hlc_snap),
            HlcVisibilityOutcome::Uncertain {
                version_ts: inside_logical
            }
        );
        let inside_mid = HlcTimestamp::new(10_250, 2);
        let outcome = evaluate_hlc_visibility(Some(inside_mid), &hlc_snap);
        assert_eq!(
            outcome,
            HlcVisibilityOutcome::Uncertain {
                version_ts: inside_mid
            }
        );
        assert!(outcome.is_uncertain());
        assert!(!outcome.is_visible());

        let at_upper_bound = HlcTimestamp::new(10_500, u32::MAX);
        assert_eq!(
            evaluate_hlc_visibility(Some(at_upper_bound), &hlc_snap),
            HlcVisibilityOutcome::Uncertain {
                version_ts: at_upper_bound
            }
        );

        // Restarting the read snapshot at version_ts makes the version Visible.
        let restarted = hlc_snap.restarted_at(inside_mid);
        assert_eq!(restarted.read_ts, inside_mid);
        assert_eq!(
            evaluate_hlc_visibility(Some(inside_mid), &restarted),
            HlcVisibilityOutcome::Visible
        );

        // Strictly beyond read_ts + max_offset_ms -> Invisible.
        assert_eq!(
            evaluate_hlc_visibility(Some(HlcTimestamp::new(10_501, 0)), &hlc_snap),
            HlcVisibilityOutcome::Invisible
        );

        // Legacy local-only versions without commit_hlc fall back to Xid visibility.
        assert_eq!(
            evaluate_hlc_visibility(None, &hlc_snap),
            HlcVisibilityOutcome::Visible
        );

        // Combined Snapshot + HlcReadSnapshot respects both Xid and HLC bounds.
        let m = SnapshotManager::new();
        let committed = m.begin();
        m.commit(committed);
        let in_progress = m.begin();
        let hlc_snapshot = m
            .fresh_read_snapshot()
            .with_hlc_read(HlcReadSnapshot::with_default_offset(read_ts));
        assert_eq!(
            hlc_snapshot.sees(committed, XID_NONE, Some(HlcTimestamp::new(9_900, 0))),
            HlcVisibilityOutcome::Visible
        );
        assert_eq!(
            hlc_snapshot.sees(committed, XID_NONE, Some(inside_mid)),
            HlcVisibilityOutcome::Uncertain {
                version_ts: inside_mid
            }
        );
        assert_eq!(
            hlc_snapshot.sees(committed, XID_NONE, Some(HlcTimestamp::new(10_600, 0))),
            HlcVisibilityOutcome::Invisible
        );
        assert_eq!(
            hlc_snapshot.sees(committed, XID_NONE, None),
            HlcVisibilityOutcome::Visible
        );
        // Uncommitted writer stays Invisible regardless of HLC.
        assert_eq!(
            hlc_snapshot.sees(in_progress, XID_NONE, Some(HlcTimestamp::new(9_000, 0))),
            HlcVisibilityOutcome::Invisible
        );

        let closed = HlcReadSnapshot::closed(read_ts);
        assert_eq!(closed.read_ts, read_ts);
        assert_eq!(closed.max_offset_ms, 0);
        assert_eq!(
            evaluate_hlc_visibility(Some(HlcTimestamp::new(10_001, 0)), &closed),
            HlcVisibilityOutcome::Invisible
        );
    }
    #[test]
    fn xid_time_ring_computes_conservative_retention_floor() {
        let mgr = SnapshotManager::new();
        assert_eq!(mgr.xid_floor_for_retention_ms(100_000, 60_000), None);
        mgr.record_xid_timestamp(10, 10_000);
        mgr.record_xid_timestamp(25, 50_000);
        mgr.record_xid_timestamp(40, 80_000);
        // Zero retention never holds back vacuum.
        assert_eq!(mgr.xid_floor_for_retention_ms(90_000, 0), None);
        // Retention floor at 90_000 - 60_000 = 30_000 holds back from xid 25 (50_000ms),
        // allowing xid 10 (10_000ms) to be reclaimed.
        assert_eq!(mgr.xid_floor_for_retention_ms(90_000, 60_000), Some(25));
        // Retention floor at 100_000 - 95_000 = 5_000 holds back from the earliest xid 10.
        assert_eq!(mgr.xid_floor_for_retention_ms(100_000, 95_000), Some(10));
        // Once all samples are older than retention_ms + sample interval, nothing is held back.
        assert_eq!(mgr.xid_floor_for_retention_ms(200_000, 60_000), None);
    }
    #[test]
    fn read_only_transaction_leaves_writer_atomics_idle_and_retains_snapshot_horizon() {
        let mgr = SnapshotManager::new();
        let committed = mgr.allocate_committed_xid();
        let _cached = mgr.fresh_read_snapshot_arc();
        let (ro_commit, ro_snap) = mgr.begin_read_only_transaction();
        assert!(!mgr.is_active(ro_commit));
        assert_eq!(mgr.oldest_active_xid(), None);
        assert!(mgr.is_idle_for_point_read());
        assert!(!mgr.has_active_real_writers_of("orders"));
        assert_eq!(mgr.active_count.load(Ordering::Acquire), 0);
        assert_eq!(mgr.min_active_xid.load(Ordering::Acquire), u64::MAX);
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 0);
        assert!(ro_snap.sees(committed, XID_NONE));
        let later = mgr.allocate_committed_xid();
        assert!(!ro_snap.sees(later, XID_NONE));
        assert!(
            mgr.oldest_required_xid()
                .expect("invariant: read-only tx must retain horizon")
                <= ro_commit
        );
        assert!(
            mgr.oldest_live_required_xid()
                .expect("invariant: read-only tx must retain live horizon")
                <= ro_commit
        );
        mgr.commit(ro_commit);
        assert_eq!(mgr.oldest_required_xid(), None);
        assert_eq!(mgr.aborted_count.load(Ordering::Acquire), 0);

        // Rolling back a read-only tx must NOT pollute aborted_count or untracked visibility rev.
        let (_, _, untracked_before) = mgr.checkpoint_projection_state();
        let (ro_abort, _) = mgr.begin_read_only_transaction();
        assert!(mgr.oldest_required_xid().is_some());
        mgr.rollback(ro_abort);
        assert_eq!(mgr.oldest_required_xid(), None);
        assert!(!mgr.is_aborted(ro_abort));
        assert_eq!(mgr.aborted_count.load(Ordering::Acquire), 0);
        let (_, _, untracked_after) = mgr.checkpoint_projection_state();
        assert_eq!(untracked_after, untracked_before);
    }
    #[test]
    fn has_active_real_writers_of_tracks_idle_scoped_unscoped_and_replay_writers() {
        let mgr = SnapshotManager::new();
        assert!(!mgr.has_active_real_writers_of("orders"));

        let idle = mgr.begin_transaction();
        assert!(!mgr.has_active_real_writers_of("orders"));
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 0);

        mgr.will_change(idle, "other");
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 1);
        assert!(mgr.has_active_real_writers_of("other"));
        assert!(!mgr.has_active_real_writers_of("orders"));

        mgr.will_change_listed(idle, "orders");
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 1);
        assert!(mgr.has_active_real_writers_of("orders"));
        mgr.commit(idle);
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 0);
        assert!(!mgr.has_active_real_writers_of("orders"));

        let scoped = mgr.begin_listed_in("other");
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 1);
        assert!(mgr.has_active_real_writers_of("other"));
        assert!(!mgr.has_active_real_writers_of("orders"));
        mgr.rollback(scoped);
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 0);

        let unscoped = mgr.begin();
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 1);
        assert!(mgr.has_active_real_writers_of("orders"));
        mgr.commit(unscoped);
        assert_eq!(mgr.active_real_writers.load(Ordering::Acquire), 0);

        let _ = mgr.allocate_replayed_xid();
        assert!(mgr.has_active_real_writers_of("orders"));
    }
    #[test]
    fn serializable_read_only_transaction_retains_ssi_state_across_other_commits() {
        let mgr = SnapshotManager::new();
        let (ro, _) = mgr.begin_read_only_transaction();
        mgr.begin_serializable(ro);
        mgr.record_serializable_read(ro, "accounts", EntityId::new(1));

        let writer = mgr.begin_transaction();
        mgr.begin_serializable(writer);
        let write_set = HashSet::from([("accounts".to_string(), EntityId::new(1))]);
        assert!(!mgr.serializable_commit_would_be_dangerous(writer, &write_set));
        mgr.commit(writer);

        // Even though state.active is empty after writer committed, ro is still open
        // in state.transactions, so SSI state must NOT have been pruned.
        assert_eq!(mgr.oldest_active_xid(), None);
        assert!(mgr.state.read().serializable.contains_key(&ro));
        mgr.commit(ro);
        assert!(mgr.state.read().serializable.is_empty());
    }
}
