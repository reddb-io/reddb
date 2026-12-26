//! What a server does with its own ranges when it starts.
//!
//! The log of decisions names it as their owner, but its disk may be empty, or
//! older than the copies: a new volume, a restored folder, a snapshot of the
//! machine. So it reads and writes nothing in such a range until the leader has
//! compared its position with the positions of enough copies. The leader then
//! opens the range, or makes a copy that is ahead the new owner. Both are
//! decisions in the log that name the start they were made for.

use super::*;
use reddb_grpc_proto::supervisor::OwnedRangeAtStart;
use std::hash::{BuildHasher, Hasher};

/// The error of a range that is still closed. The range and the servers that it
/// waits for follow.
pub(crate) const RANGE_NOT_COMPARED: &str = "range is closed until its copies are compared";

type RangeKey = (String, u64);

#[derive(Clone, Copy, Default)]
struct UncheckedOwner {
    /// The log on this disk named this node as the owner before it heard from
    /// any other node. So the disk is at least not an empty one.
    in_own_log: bool,
}

/// The ranges of one starting owner, as the leader knows them.
#[derive(Clone, Default)]
pub(crate) struct StartingOwner {
    pub(crate) start_id: u64,
    /// With the time from which on the answers of the copies count: before it
    /// the process of the last start could still write.
    pub(crate) ranges: BTreeMap<RangeKey, (Option<Instant>, OwnedRangeAtStart)>,
}

// The durable decision names the start but does not persist the answers
// used by verdict(). Capture them only for the range armed by the test.
#[cfg(test)]
pub(super) struct OpenProbe {
    pub(super) before: WireRangeOwnership,
    pub(super) committed: std::sync::OnceLock<CommittedOpen>,
}

#[cfg(test)]
pub(super) struct CommittedOpen {
    pub(super) entry: reddb_file::DurableControlPlaneEntry,
    pub(super) start_id: u64,
    pub(super) answers: usize,
    pub(super) silent: Vec<String>,
}

pub(super) struct OwnerStart {
    #[cfg(test)]
    pub(super) open_probe: std::sync::OnceLock<Arc<OpenProbe>>,
    /// Another number at every start, never zero.
    id: u64,
    /// The log of decisions on this disk has been read.
    own_log_read: AtomicBool,
    /// This node has every decision that a leader knew after the start.
    joined: AtomicBool,
    unchecked: Mutex<BTreeMap<RangeKey, UncheckedOwner>>,
    /// Opened by a decision that was made for this start.
    opened: Mutex<BTreeSet<RangeKey>>,
    /// Opened for a leader of an older version, which compares nothing.
    not_compared: Mutex<BTreeSet<RangeKey>>,
    /// Ranges in which a copy answered with a position that this owner never
    /// gave out.
    pub(super) behind: Arc<Mutex<BTreeSet<RangeKey>>>,
    /// The servers that the leader waits for, on the owner.
    waits_for: Mutex<Vec<String>>,
    /// The same on the leader, for each owner.
    silent: Mutex<BTreeMap<String, Vec<String>>>,
    logged: Mutex<Option<Instant>>,
}

impl OwnerStart {
    pub(super) fn new() -> Self {
        let id = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish();
        Self {
            #[cfg(test)]
            open_probe: std::sync::OnceLock::new(),
            id: id.max(1),
            own_log_read: AtomicBool::new(false),
            joined: AtomicBool::new(false),
            unchecked: Mutex::new(BTreeMap::new()),
            opened: Mutex::new(BTreeSet::new()),
            not_compared: Mutex::new(BTreeSet::new()),
            behind: Arc::new(Mutex::new(BTreeSet::new())),
            waits_for: Mutex::new(Vec::new()),
            silent: Mutex::new(BTreeMap::new()),
            logged: Mutex::new(None),
        }
    }
}

/// What the leader does with a range of a starting owner.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Too few copies answered. This many have to.
    Wait(usize),
    Open,
    /// A copy is ahead, or the owner has only a part of the rows.
    TakeOver(Vec<NodeIdentity>, (u64, u64)),
}

/// One copy's answer. A copy without a stored position says that it is empty.
#[derive(Clone)]
struct CopyAnswer {
    id: NodeIdentity,
    position: CopyPosition,
    empty: bool,
}

/// A row is confirmed when the owner and `replication_factor / 2` copies hold
/// it. So the answers must leave out fewer holders than that. The owner counts
/// as one of them only if nothing says that its disk lost rows. `last` is the
/// position that it reported before the start.
fn verdict(
    own: &OwnedRangeAtStart,
    last: Option<(u64, u64)>,
    replication_factor: usize,
    copies: usize,
    answers: &[CopyAnswer],
) -> Verdict {
    // An older node doesn't say the epoch of its rows. Then only the numbers count.
    let known = answers.iter().all(|copy| copy.position.row_epoch.is_some());
    let place = |epoch: u64, lsn: u64| match lsn {
        0 => (0, 0),
        _ => (if known { epoch } else { 0 }, lsn),
    };
    let own_place = place(own.row_epoch, own.applied_lsn);
    let trusted = own.in_own_log
        && !own.only_a_part
        && last.is_none_or(|(epoch, lsn)| own_place >= place(epoch, lsn));
    let mut needed = answers_for_takeover(replication_factor, copies) - usize::from(trusted);
    if last.is_none() {
        needed = needed.max(1);
    }
    if copies == 0 && !own.only_a_part {
        return Verdict::Open;
    }
    if answers.len() < needed {
        return Verdict::Wait(needed);
    }
    let ahead = answers
        .iter()
        .any(|copy| place(copy.position.row_epoch.unwrap_or(0), copy.position.lsn) > own_place);
    if !ahead && !own.only_a_part {
        return Verdict::Open;
    }
    let with_rows: Vec<_> = answers
        .iter()
        .filter(|copy| !copy.empty)
        .map(|copy| (copy.id.clone(), copy.position))
        .collect();
    match newest_copies(&with_rows, 1) {
        Some((candidates, newest)) => Verdict::TakeOver(candidates, newest),
        None => Verdict::Wait(needed),
    }
}

impl LiveClusterCoordinator {
    pub(crate) fn start_id(&self) -> u64 {
        self.owner_start.id
    }

    /// Until the first catalog arrives, an absent placement can mean that the
    /// local table is an empty or older copy. Check before looking up a range.
    pub(super) fn has_starting_catalog(&self) -> bool {
        self.owner_start.joined.load(Ordering::Acquire)
            || !self.supervisor.asks_copies_at_start()
            || (self.supervisor.has_confirmed_leadership()
                && self.applied_cp_index.load(Ordering::Acquire)
                    >= self.supervisor.cached_control_plane_commit_index())
    }

    pub(super) fn own_log_was_read(&self) {
        self.owner_start.own_log_read.store(true, Ordering::Release);
        let closed = self.owner_start.unchecked.lock().len();
        if closed > 0 {
            tracing::info!(target: "reddb::cluster", ranges = closed,
                "the ranges of this server stay closed until its copies are compared");
        }
    }

    fn is_own(&self, owner_id: &str) -> bool {
        node_identity_for_id(owner_id) == self.local_identity
    }

    /// Close the ranges that these decisions give to this node, before they are
    /// applied. After the start every such decision was made for an owner that
    /// this disk may not remember.
    pub(super) fn close_owned_ranges_at_start(&self, events: &[(u64, ClusterCatalogEvent)]) {
        let start = &self.owner_start;
        if start.joined.load(Ordering::Acquire) || !self.supervisor.asks_copies_at_start() {
            return;
        }
        let leads = self.supervisor.is_control_leader();
        let term = self.supervisor.current_term();
        let in_own_log = !start.own_log_read.load(Ordering::Acquire);
        for (entry_term, event) in events {
            // This leader proposed it itself, so it knows the owner's start.
            if leads && *entry_term >= term {
                continue;
            }
            let ranges: Vec<&WireRangeOwnership> = match event {
                ClusterCatalogEvent::EstablishCollection { ranges, .. }
                | ClusterCatalogEvent::FailoverRanges { ranges, .. } => ranges.iter().collect(),
                ClusterCatalogEvent::UpdateRange { range } => vec![range],
                ClusterCatalogEvent::SplitRange { retained, moved } => vec![retained, moved],
                _ => continue,
            };
            for range in ranges {
                if self.is_own(&range.owner_id) && !range.hot_mirror_replicas.is_empty() {
                    self.close_owned_range(range, in_own_log);
                }
            }
        }
    }

    pub(super) fn close_owned_range(&self, range: &WireRangeOwnership, in_own_log: bool) {
        let key = (range.collection.clone(), range.range_id);
        self.snapshot_installs
            .begin_unchecked(&key.0, key.1, range.slot_end);
        self.owner_start
            .unchecked
            .lock()
            .entry(key)
            .or_insert(UncheckedOwner { in_own_log });
    }

    /// A decision has reopened this range for the start `made_for`.
    pub(super) fn note_checked_owner(&self, key: &RangeKey, made_for: Option<u64>) {
        if made_for == Some(self.owner_start.id) {
            self.owner_start.opened.lock().insert(key.clone());
        }
    }

    /// The decisions are applied. Leave out the ranges that have another owner
    /// in the end, and open the ones that were checked.
    pub(super) fn settle_owned_ranges(&self) {
        let start = &self.owner_start;
        let keys: Vec<RangeKey> = start.unchecked.lock().keys().cloned().collect();
        if keys.is_empty() {
            start.opened.lock().clear();
            return;
        }
        let mut open = Vec::new();
        for key in keys {
            let role = CollectionId::new(&key.0).ok().and_then(|id| {
                let catalog = self.catalog.read();
                let range = catalog.range(&id, RangeId::new(key.1))?;
                Some((range.role_of(&self.local_identity), range.epoch().value()))
            });
            if role.is_some_and(|(role, _)| role == RangeRole::Owner) {
                // It was a copy at the start of the last process.
                self.taken_over.lock().remove(&key);
                if start.opened.lock().remove(&key) {
                    open.push(key);
                }
                continue;
            }
            start.unchecked.lock().remove(&key);
            if !self.snapshot_installs.is_unchecked(&key.0, key.1) {
                continue;
            }
            match role {
                // Like a copy that comes back: its new owner has to check it.
                // Before the end of the start, this is done for all of them.
                Some((RangeRole::Replica, epoch)) => {
                    if start.own_log_read.load(Ordering::Acquire) {
                        let mirror = self.range_mirror_state(&key.0, key.1);
                        mirror.state.lock().resume_epoch = Some(epoch);
                    } else {
                        self.snapshot_installs.open_unchecked(&key.0, key.1);
                    }
                }
                _ => {
                    self.snapshot_installs.open_unchecked(&key.0, key.1);
                    self.notify_install_progress();
                }
            }
        }
        start.opened.lock().clear();
        for key in open {
            self.open_owned_range(&key, true);
        }
    }

    fn open_owned_range(&self, key: &RangeKey, compared: bool) {
        let (collection, range_id) = (&key.0, key.1);
        if !self.snapshot_installs.is_unchecked(collection, range_id) {
            return;
        }
        let mirror = self.range_mirrors.lock().get(key).cloned();
        if let Some(mirror) = mirror {
            let mut state = mirror.state.lock();
            if !matches!(state.snapshot, SnapshotInstall::Idle) && state.resume_epoch.is_none() {
                return;
            }
            state.resume_epoch = None;
            state.resume_predecessor = None;
            state.pending.clear();
            state.snapshot = SnapshotInstall::Idle;
        }
        let cursor = self
            .runtime
            .get()
            .and_then(|rt| rt.db().store().range_cursor(collection, range_id).ok())
            .flatten()
            .filter(|cursor| cursor.lsn > self.local_range_applied_lsn(collection, range_id));
        if let Some(cursor) = cursor {
            self.recover_owner_position(collection, range_id, cursor);
        }
        self.owner_start.unchecked.lock().remove(key);
        if compared {
            self.owner_start.not_compared.lock().remove(key);
        } else {
            self.owner_start.not_compared.lock().insert(key.clone());
        }
        self.owner_start.behind.lock().remove(key);
        self.snapshot_installs.open_unchecked(collection, range_id);
        self.invalidate_bloom_range(collection, range_id);
        self.notify_install_progress();
        tracing::info!(target: "reddb::cluster", %collection, range_id, compared,
            lsn = self.local_range_applied_lsn(collection, range_id),
            "the owner opened its range after the start");
    }

    /// A leader's heartbeat has been applied. `knows_decisions` says that this
    /// node has all that the leader has decided.
    pub(crate) fn heard_leader(
        &self,
        compares_owners: bool,
        knows_decisions: bool,
        waits_for: Vec<String>,
    ) {
        let start = &self.owner_start;
        if knows_decisions
            && self.applied_cp_index.load(Ordering::Acquire)
                >= self.supervisor.cached_control_plane_commit_index()
        {
            start.joined.store(true, Ordering::Release);
        }
        if compares_owners {
            *start.waits_for.lock() = waits_for;
            self.close_ranges_behind_a_copy();
        } else if knows_decisions {
            let closed: Vec<_> = start.unchecked.lock().keys().cloned().collect();
            for key in closed {
                self.open_owned_range(&key, false);
            }
        }
    }

    /// A copy knows positions that this owner never gave out, so this owner
    /// lacks rows. Close the range for the same question as at a start.
    fn close_ranges_behind_a_copy(&self) {
        let behind = std::mem::take(&mut *self.owner_start.behind.lock());
        for key in behind {
            let Ok(id) = CollectionId::new(&key.0) else {
                continue;
            };
            let range = self
                .catalog
                .read()
                .range(&id, RangeId::new(key.1))
                .filter(|range| range.role_of(&self.local_identity) == RangeRole::Owner)
                .map(WireRangeOwnership::from_range);
            let Some(range) = range else {
                continue;
            };
            let lock = self.range_write_lock(&key.0, key.1);
            let guard = lock.try_lock();
            if guard.is_none() {
                self.owner_start.behind.lock().insert(key);
                continue;
            }
            self.close_owned_range(&range, false);
            tracing::warn!(target: "reddb::cluster", collection = %key.0, range_id = key.1,
                "a copy is ahead of this owner; the range is closed until the copies are compared");
        }
    }

    /// The owned ranges that no leader has checked since this start.
    pub(crate) fn owned_at_start_proto(&self) -> Vec<OwnedRangeAtStart> {
        let unchecked = self.owner_start.unchecked.lock().clone();
        let mut owned = Vec::with_capacity(unchecked.len());
        for ((collection, range_id), start) in unchecked {
            let epoch = CollectionId::new(&collection).ok().and_then(|id| {
                let catalog = self.catalog.read();
                let range = catalog.range(&id, RangeId::new(range_id))?;
                (range.role_of(&self.local_identity) == RangeRole::Owner)
                    .then(|| range.epoch().value())
            });
            let Some(ownership_epoch) = epoch else {
                continue;
            };
            let stored = match self.runtime.get() {
                Some(rt) => rt.db().store().range_cursor(&collection, range_id),
                None => Ok(None),
            };
            let mut only_a_part =
                stored.is_err() || !self.snapshot_installs.is_unchecked(&collection, range_id);
            let key = (collection, range_id);
            let mirror = self.range_mirrors.lock().get(&key).cloned();
            if let Some(mirror) = mirror {
                only_a_part |= mirror.state.try_lock().is_none_or(|state| {
                    !matches!(state.snapshot, SnapshotInstall::Idle) && state.resume_epoch.is_none()
                });
            }
            let stored = stored
                .ok()
                .flatten()
                .map_or((0, 0), |at| (at.epoch, at.lsn));
            let applied = self
                .range_watermarks
                .read()
                .get(&key)
                .map_or((0, 0), |&(_, lsn, epoch)| (epoch, lsn));
            let (row_epoch, applied_lsn) = stored.max(applied);
            owned.push(OwnedRangeAtStart {
                collection: key.0,
                range_id,
                ownership_epoch,
                row_epoch,
                applied_lsn,
                in_own_log: start.in_own_log,
                only_a_part,
            });
        }
        owned
    }

    /// The epoch for which this owner vouches that it has every confirmed row.
    pub(super) fn vouched_epoch(&self, collection: &str, range_id: u64, epoch: u64) -> u64 {
        let key = (collection.to_owned(), range_id);
        if self.owner_start.not_compared.lock().contains(&key) {
            return self
                .range_watermarks
                .read()
                .get(&key)
                .map_or(0, |&(_, _, row_epoch)| row_epoch);
        }
        epoch
    }

    /// The position of the rows that this copy holds, if it has all of them.
    pub(super) fn held_position(
        &self,
        collection: &str,
        range_id: u64,
        state: &RangeMirrorState,
    ) -> Option<(u64, u64)> {
        let applied = self
            .range_watermarks
            .read()
            .get(&(collection.to_owned(), range_id))
            .map(|&(_, lsn, epoch)| (epoch, lsn));
        if applied.is_some() || state.resume_epoch.is_none() {
            return applied;
        }
        let store = self.runtime_ref().ok()?.db().store();
        let cursor = store.range_cursor(collection, range_id).ok()??;
        Some((cursor.epoch, cursor.lsn))
    }

    /// Why this range is closed, `None` if it is not closed by the start.
    pub(super) fn not_compared_error(&self, collection: &str, range_id: u64) -> Option<RedDBError> {
        let key = (collection.to_owned(), range_id);
        if !self.owner_start.unchecked.lock().contains_key(&key) {
            return None;
        }
        let waits_for = self.owner_start.waits_for.lock().join(", ");
        let waits_for = if waits_for.is_empty() {
            "the leader of the cluster".to_owned()
        } else {
            waits_for
        };
        Some(RedDBError::Query(format!(
            "{RANGE_NOT_COMPARED}: {collection}/{range_id} on {} waits for {waits_for}",
            self.config.node_id
        )))
    }

    /// The same for a whole collection, of which one range is enough.
    pub(super) fn collection_not_compared_error(&self, collection: &str) -> Option<RedDBError> {
        let first = self
            .owner_start
            .unchecked
            .lock()
            .range((collection.to_owned(), 0)..=(collection.to_owned(), u64::MAX))
            .next()
            .map(|((_, range_id), _)| *range_id)?;
        self.not_compared_error(collection, first)
    }

    /// For the readiness answer: how many ranges are closed, and whom they wait for.
    pub(super) fn ranges_not_compared(&self) -> (usize, Vec<String>) {
        let closed = self.owner_start.unchecked.lock().len();
        let waits_for = if closed == 0 {
            Vec::new()
        } else {
            self.owner_start.waits_for.lock().clone()
        };
        (closed, waits_for)
    }

    /// The servers that a starting owner waits for, as the leader knows them.
    pub(crate) fn silent_copies_of(&self, owner: &str) -> Vec<String> {
        self.owner_start
            .silent
            .lock()
            .get(owner)
            .cloned()
            .unwrap_or_default()
    }

    /// The start that each new owner in `ranges` was asked in.
    pub(super) fn starts_of_owners(&self, ranges: &[WireRangeOwnership]) -> BTreeMap<String, u64> {
        let owners: BTreeSet<&String> = ranges.iter().map(|range| &range.owner_id).collect();
        owners
            .into_iter()
            .filter_map(|owner| {
                let start = if self.is_own(owner) {
                    Some(self.owner_start.id)
                } else {
                    self.supervisor.peer_start_id(owner)
                };
                Some((owner.clone(), start?))
            })
            .collect()
    }

    fn copy_answer(
        &self,
        range: &RangeOwnership,
        id: &NodeIdentity,
        asked_from: Instant,
    ) -> Option<CopyAnswer> {
        let name = node_id_from_identity(id);
        let position = self.takeover_position(range, &name, asked_from);
        let empty = position.is_none()
            && if name == self.config.node_id {
                self.is_empty_copy(range)
            } else {
                self.supervisor.peer_copy_is_empty(
                    &name,
                    range.collection().as_str(),
                    range.range_id().value(),
                    range.epoch().value(),
                    asked_from,
                )
            };
        let position = position.or(empty.then_some(CopyPosition {
            row_epoch: Some(0),
            lsn: 0,
            unchecked: true,
        }))?;
        Some(CopyAnswer {
            id: id.clone(),
            position,
            empty,
        })
    }

    /// The leader compares the owners that have just started with their copies.
    /// True if it should ask again at once, because the first answers are still
    /// on their way or a decision has to reach its owner.
    pub(crate) async fn check_starting_owners(self: &Arc<Self>) -> bool {
        if !self.supervisor.is_control_leader() {
            return false;
        }
        let term = self.supervisor.current_term();
        // A decision that is still open may name another owner.
        if !self.supervisor.open_decisions().is_empty() {
            return false;
        }
        self.sync_from_supervisor_log();
        if self.applied_cp_index.load(Ordering::Acquire)
            < self.supervisor.cached_control_plane_commit_index()
        {
            return true;
        }
        self.owner_start.joined.store(true, Ordering::Release);
        self.close_ranges_behind_a_copy();
        let mut owners = self.supervisor.starting_owners();
        let own = self.owned_at_start_proto();
        if !own.is_empty() {
            let since = self.supervisor.leader_since();
            let ranges = own
                .into_iter()
                .map(|range| ((range.collection.clone(), range.range_id), (since, range)))
                .collect();
            let start_id = self.owner_start.id;
            owners.insert(
                self.config.node_id.clone(),
                StartingOwner { start_id, ranges },
            );
        }
        if owners.is_empty() {
            self.owner_start.silent.lock().clear();
            self.owner_start.waits_for.lock().clear();
            return false;
        }

        let mut scratch = self.catalog_snapshot();
        let mut owner_load = BTreeMap::<NodeIdentity, usize>::new();
        for range in scratch.entries() {
            *owner_load.entry(range.owner().clone()).or_default() += 1;
        }
        let mut decided = Vec::new();
        #[cfg(test)]
        let mut observed_open = None;
        let (mut opened, mut replaced) = (0_usize, 0_usize);
        let mut silent_of = BTreeMap::<String, BTreeSet<String>>::new();
        let mut waiting = Vec::new();
        let mut first_answers = false;
        for (owner, start) in &owners {
            let owner_identity = node_identity_for_id(owner);
            for ((collection, range_id), (since, own)) in &start.ranges {
                let Ok(id) = CollectionId::new(collection) else {
                    continue;
                };
                let range = scratch
                    .range(&id, RangeId::new(*range_id))
                    .filter(|range| {
                        range.owner() == &owner_identity
                            && range.epoch().value() == own.ownership_epoch
                    })
                    .cloned();
                let (Some(range), Some(since)) = (range, *since) else {
                    continue;
                };
                let copies: Vec<_> = range
                    .hot_mirror_replicas()
                    .iter()
                    .filter(|copy| **copy != owner_identity)
                    .collect();
                let mut answers = Vec::with_capacity(copies.len());
                let mut silent = Vec::new();
                for copy in &copies {
                    match self.copy_answer(&range, copy, since) {
                        Some(answer) => answers.push(answer),
                        None => silent.push(node_id_from_identity(copy)),
                    }
                }
                let last = self
                    .supervisor
                    .last_position_before_start(owner, collection, *range_id);
                let factor = range.placement().replication_factor();
                match verdict(own, last, factor, copies.len(), &answers) {
                    Verdict::Wait(needed) => {
                        first_answers |= since.elapsed() < Duration::from_secs(1);
                        silent_of
                            .entry(owner.clone())
                            .or_default()
                            .extend(silent.iter().cloned());
                        waiting.push((owner, collection, *range_id, answers.len(), needed, silent));
                    }
                    Verdict::Open => {
                        let mut wire = WireRangeOwnership::from_range(&range);
                        wire.catalog_version += 1;
                        // A silent copy may hold a row that nobody confirmed. In a
                        // new epoch this owner can give its number to another row.
                        if !silent.is_empty() {
                            wire.ownership_epoch += 1;
                        }
                        let valid = wire
                            .to_range_ownership()
                            .is_ok_and(|entry| scratch.apply_update(entry).is_ok());
                        if valid {
                            #[cfg(test)]
                            if let Some(probe) = self
                                .owner_start
                                .open_probe
                                .get()
                                .filter(|p| p.before == WireRangeOwnership::from_range(&range))
                            {
                                observed_open =
                                    Some((probe, start.start_id, answers.len(), silent));
                            }
                            decided.push(wire);
                            opened += 1;
                        }
                    }
                    Verdict::TakeOver(candidates, newest) => {
                        let plan = Self::plan_takeover(
                            &mut scratch,
                            &mut owner_load,
                            &range,
                            candidates,
                            newest,
                        );
                        if let Some((wire, _)) = plan {
                            tracing::warn!(target: "reddb::cluster", %collection,
                                range_id = *range_id, %owner, new_owner = %wire.owner_id,
                                owner_position = ?(own.row_epoch, own.applied_lsn),
                                copy_position = ?newest,
                                "a server started with fewer rows than a copy; the copy takes over");
                            decided.push(wire);
                            replaced += 1;
                        }
                    }
                }
            }
        }
        *self.owner_start.silent.lock() = silent_of
            .into_iter()
            .map(|(owner, silent)| (owner, silent.into_iter().collect()))
            .collect();
        *self.owner_start.waits_for.lock() = self.silent_copies_of(&self.config.node_id);
        if !first_answers {
            if let Some((owner, collection, range_id, answers, needed, silent)) = waiting.first() {
                let mut logged = self.owner_start.logged.lock();
                if logged.is_none_or(|at| at.elapsed() >= Duration::from_secs(10)) {
                    *logged = Some(Instant::now());
                    tracing::warn!(target: "reddb::cluster", %owner, ranges = waiting.len(),
                        %collection, range_id, answers, needed, ?silent,
                        "ranges stay closed after the start of their owner: too few copies \
                         answered to be sure that it has every confirmed row");
                }
            }
        }
        if decided.is_empty() {
            return first_answers;
        }
        let starts = self.starts_of_owners(&decided);
        let event = ClusterCatalogEvent::FailoverRanges {
            ranges: decided,
            starts,
        };
        let Ok(payload) = serde_json::to_vec(&event) else {
            return false;
        };
        #[cfg(test)]
        let observed_open = observed_open.map(|reason| (reason, payload.clone()));
        let proposal = SupervisorControlPlaneProposal {
            kind: u32::from(DurableControlPlaneKind::OwnershipTransition.as_u8()),
            payload,
            ..Default::default()
        };
        // Another leader has not heard these answers. It asks for itself.
        let reply = self.supervisor.propose_in_term(proposal, Some(term)).await;
        if reply.committed {
            #[cfg(test)]
            if let Some(((probe, start_id, answers, silent), payload)) = observed_open {
                let _ = probe.committed.set(CommittedOpen {
                    entry: reddb_file::DurableControlPlaneEntry {
                        index: reply.index,
                        term: reply.term,
                        kind: DurableControlPlaneKind::OwnershipTransition,
                        payload,
                    },
                    start_id,
                    answers,
                    silent,
                });
            }
            self.sync_from_supervisor_log();
            tracing::info!(target: "reddb::cluster", opened, replaced, waiting = waiting.len(),
                "compared the ranges of the servers that started");
        }
        reply.committed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(name: &str, row_epoch: Option<u64>, lsn: u64) -> CopyAnswer {
        CopyAnswer {
            id: node_identity_for_id(name),
            position: CopyPosition {
                row_epoch,
                lsn,
                unchecked: false,
            },
            empty: false,
        }
    }

    fn own(row_epoch: u64, applied_lsn: u64) -> OwnedRangeAtStart {
        OwnedRangeAtStart {
            row_epoch,
            applied_lsn,
            in_own_log: true,
            ..Default::default()
        }
    }

    fn takes_over(verdict: Verdict) -> Vec<String> {
        match verdict {
            Verdict::TakeOver(ids, _) => ids.iter().map(node_id_from_identity).collect(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_majority_opens_an_owner_that_kept_its_rows() {
        let one = [answer("b", Some(1), 48)];
        let last = Some((1, 48));
        assert_eq!(verdict(&own(1, 48), last, 3, 2, &one), Verdict::Open);
        // A leader that has just started knows no last position.
        assert_eq!(verdict(&own(1, 48), None, 3, 2, &one), Verdict::Open);
        assert_eq!(verdict(&own(1, 48), last, 3, 2, &[]), Verdict::Wait(1));
        // Five holders: the owner and two copies confirm a row.
        assert_eq!(verdict(&own(1, 48), last, 5, 4, &one), Verdict::Wait(2));
    }

    #[test]
    fn an_owner_that_lost_rows_has_no_voice() {
        let one = [answer("b", Some(1), 20)];
        let both = [answer("b", Some(1), 20), answer("c", Some(1), 48)];
        let last = Some((1, 48));
        // An old disk: the one copy that answered is not ahead of it.
        assert_eq!(verdict(&own(1, 20), last, 3, 2, &one), Verdict::Wait(2));
        assert_eq!(takes_over(verdict(&own(1, 20), last, 3, 2, &both)), ["c"]);
        // An empty disk: its own log doesn't know the range.
        let empty = OwnedRangeAtStart::default();
        assert_eq!(verdict(&empty, None, 3, 2, &one), Verdict::Wait(2));
        assert_eq!(takes_over(verdict(&empty, None, 3, 2, &both)), ["c"]);
        // A range that never had a row.
        let mut none = [answer("b", Some(0), 0), answer("c", Some(0), 0)];
        none[1].empty = true;
        assert_eq!(verdict(&empty, None, 3, 2, &none), Verdict::Open);
    }

    #[test]
    fn a_range_with_one_copy_opens_only_at_its_last_position() {
        let last = Some((1, 48));
        assert_eq!(verdict(&own(1, 48), last, 2, 1, &[]), Verdict::Open);
        assert_eq!(verdict(&own(1, 47), last, 2, 1, &[]), Verdict::Wait(1));
        assert_eq!(verdict(&own(1, 48), None, 2, 1, &[]), Verdict::Wait(1));
        assert_eq!(verdict(&own(1, 48), None, 1, 0, &[]), Verdict::Open);
    }

    #[test]
    fn epochs_count_before_numbers() {
        let newer = [answer("b", Some(2), 30)];
        assert_eq!(takes_over(verdict(&own(1, 48), None, 3, 2, &newer)), ["b"]);
        let older = [answer("b", Some(1), 60)];
        assert_eq!(verdict(&own(2, 48), None, 3, 2, &older), Verdict::Open);
        // An older version names no epoch.
        let unknown = [answer("b", None, 60)];
        assert_eq!(
            takes_over(verdict(&own(2, 48), None, 3, 2, &unknown)),
            ["b"]
        );
    }

    #[test]
    fn a_part_of_the_rows_never_opens() {
        let mut part = own(1, 48);
        part.only_a_part = true;
        let both = [answer("b", Some(1), 48), answer("c", Some(1), 48)];
        assert_eq!(verdict(&part, None, 3, 2, &both[..1]), Verdict::Wait(2));
        let ids = takes_over(verdict(&part, None, 3, 2, &both));
        assert_eq!(ids, ["b", "c"]);
        assert_eq!(verdict(&part, None, 1, 0, &[]), Verdict::Wait(1));
    }
}
