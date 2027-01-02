use super::*;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

pub(crate) const DISK_RESERVE_BYTES: u64 = 64 << 20;
const RESERVE_PART_OF_DISK: u64 = 10;
const LOG_AHEAD: u64 = 8 << 20;
const SMALL_WRITE: u64 = 64 << 10;
pub(crate) const WORTH_A_SAVE: u64 = 4 << 20;
const REPLICAS_BEHIND: u64 = 16 << 20;
const COPIES_IN_PAGES: u64 = 2;
const BYTES_PER_MICROSECOND: u64 = (COPIES_IN_PAGES + 2) * 4_000;
const LONGEST_WITHOUT_A_LOOK_US: u64 = 1_000_000;
const MORE_TO_START_AGAIN: u64 = 4;
#[cfg(test)]
const REAL_DISK: u64 = u64::MAX;

#[cfg(test)]
thread_local! {
    pub(crate) static FREE_AT_START: std::cell::Cell<u64> = const { std::cell::Cell::new(REAL_DISK) };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RoomUse {
    Takes,
    Frees,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NoRoom {
    pub(crate) free: u64,
    pub(crate) needed: u64,
    pub(crate) because: Option<String>,
}

pub(crate) struct HeldByLog {
    pub(crate) text: String,
    pub(crate) replica: Option<String>,
}

pub(crate) type LogForReplicas = dyn Fn(u64) -> Option<HeldByLog> + Send + Sync;

const BETWEEN_NAMES: std::time::Duration = std::time::Duration::from_secs(60);

impl std::fmt::Display for NoRoom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let megabytes = |bytes: u64| bytes.div_ceil(1 << 20);
        write!(
            f,
            "the disk is almost full: {} MB free, {} MB needed",
            self.free >> 20,
            megabytes(self.needed)
        )?;
        if let Some(because) = &self.because {
            write!(f, ". {because}")?;
        }
        f.write_str(
            ". Nothing was changed. Reads and DELETE still work, and writes go on by themselves \
             when there is room",
        )
    }
}

impl From<NoRoom> for crate::api::RedDBError {
    fn from(no_room: NoRoom) -> Self {
        Self::QuotaExceeded(format!(
            "storage:disk_space:{}:{}: {no_room}",
            no_room.free, no_room.needed
        ))
    }
}

impl From<NoRoom> for StoreError {
    fn from(no_room: NoRoom) -> Self {
        Self::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            no_room.to_string(),
        ))
    }
}

#[derive(Clone, Copy)]
struct Seen {
    free: u64,
    reserve: u64,
    log: u64,
    pages: u64,
    logs: u64,
}

pub(crate) struct RoomTaken {
    all: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for RoomTaken {
    fn drop(&mut self) {
        self.all.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

pub(super) struct DiskRoom {
    reserve: AtomicU64,
    taken: Arc<AtomicU64>,
    refusing: AtomicBool,
    log_for_replicas: parking_lot::RwLock<Option<Arc<LogForReplicas>>>,
    replica_named: parking_lot::Mutex<Option<Instant>>,
    started: Instant,
    next_look: AtomicU64,
    seen: parking_lot::RwLock<Option<Seen>>,
    #[cfg(test)]
    free_for_test: AtomicU64,
    #[cfg(test)]
    refuse_rows_for_test: AtomicBool,
}

impl Default for DiskRoom {
    fn default() -> Self {
        Self {
            reserve: AtomicU64::new(DISK_RESERVE_BYTES),
            taken: Arc::default(),
            refusing: AtomicBool::new(false),
            log_for_replicas: parking_lot::RwLock::new(None),
            replica_named: parking_lot::Mutex::new(None),
            started: Instant::now(),
            next_look: AtomicU64::new(0),
            seen: parking_lot::RwLock::new(None),
            #[cfg(test)]
            free_for_test: AtomicU64::new(FREE_AT_START.get()),
            #[cfg(test)]
            refuse_rows_for_test: AtomicBool::new(false),
        }
    }
}

impl DiskRoom {
    fn of_disk(&self, path: &Path) -> Option<(u64, u64)> {
        #[cfg(test)]
        {
            let free = self.free_for_test.load(Ordering::Acquire);
            if free != REAL_DISK {
                return Some((free, u64::MAX));
            }
        }
        #[cfg(not(target_family = "wasm"))]
        {
            let stats = fs2::statvfs(path).ok()?;
            Some((stats.available_space(), stats.total_space())).filter(|(_, total)| *total > 0)
        }
        #[cfg(target_family = "wasm")]
        {
            let _ = path;
            None
        }
    }
}

impl UnifiedStore {
    pub(crate) fn set_disk_reserve(&self, bytes: u64) {
        self.disk_room.reserve.store(bytes, Ordering::Release);
        self.look_at_the_disk_again();
    }
    pub(crate) fn has_log_for_replicas(&self, log: Arc<LogForReplicas>) {
        *self.disk_room.log_for_replicas.write() = Some(log);
        self.look_at_the_disk_again();
    }
    pub(crate) fn explain_no_room(&self, mut no_room: NoRoom) -> NoRoom {
        let log = self.disk_room.log_for_replicas.read().clone();
        if let Some(log) = log.filter(|_| no_room.because.is_none()) {
            let held = log(no_room.needed.saturating_sub(no_room.free));
            if let Some(replica) = held.as_ref().and_then(|held| held.replica.as_ref()) {
                let mut named = self.disk_room.replica_named.lock();
                if named.is_none_or(|named| named.elapsed() >= BETWEEN_NAMES) {
                    *named = Some(Instant::now());
                    tracing::warn!(
                        %replica,
                        "the disk is almost full, and this replica is furthest behind"
                    );
                }
            }
            no_room.because = held.map(|held| held.text);
        }
        no_room
    }
    pub(crate) fn look_at_the_disk_again(&self) {
        self.disk_room.next_look.store(0, Ordering::Release);
    }
    #[cfg(test)]
    pub(crate) fn set_free_disk_for_test(&self, bytes: Option<u64>) {
        self.disk_room
            .free_for_test
            .store(bytes.unwrap_or(REAL_DISK), Ordering::Release);
        self.look_at_the_disk_again();
    }
    #[cfg(test)]
    pub(crate) fn refuse_rows_for_test(&self, refuse: bool) {
        self.disk_room
            .refuse_rows_for_test
            .store(refuse, Ordering::Release);
    }
    fn disk_room(&self) -> Option<Seen> {
        let room = &self.disk_room;
        let reserve = room.reserve.load(Ordering::Acquire);
        let (Some(pager), Some(path)) = (&self.pager, &self.db_path) else {
            return None;
        };
        if reserve == 0 || pager.is_read_only() {
            return None;
        }
        let now = room.started.elapsed().as_micros() as u64;
        if now < room.next_look.load(Ordering::Acquire) {
            return *room.seen.read();
        }
        let last = *room.seen.read();
        let more_lanes = self.commit.as_ref().map_or(0, |log| log.lane_count() - 1);
        let for_replicas = room.log_for_replicas.read().is_some();
        let ahead = LOG_AHEAD * more_lanes as u64 + REPLICAS_BEHIND * u64::from(for_replicas);
        let seen = room.of_disk(path).map(|(free, total)| {
            let reserve = (reserve + 2 * ahead).min(total / RESERVE_PART_OF_DISK);
            let log = self.commit.as_ref().and_then(|commit| commit.wal_len_now());
            let pages = pager.free_page_count_now();
            Seen {
                free,
                reserve,
                log: log.unwrap_or(last.map_or(0, |last| last.log)),
                pages: pages.map_or(last.map_or(0, |last| last.pages), |pages| {
                    u64::from(pages) * reddb_file::PAGED_PAGE_SIZE as u64
                }),
                logs: 1 + u64::from(for_replicas),
            }
        });
        let wait = seen.map_or(LONGEST_WITHOUT_A_LOOK_US, |seen| {
            (seen.free.saturating_sub(self.to_begin(seen)) / BYTES_PER_MICROSECOND)
                .min(LONGEST_WITHOUT_A_LOOK_US)
        });
        *room.seen.write() = seen;
        room.next_look.store(now + wait, Ordering::Release);
        seen
    }
    pub(crate) fn check_disk_room(&self, room_use: RoomUse) -> Result<(), NoRoom> {
        let Some(seen) = self.disk_room() else {
            return Ok(());
        };
        let taken = self.disk_room.taken.load(Ordering::Acquire);
        let needed = match room_use {
            RoomUse::Takes => self.to_begin(seen).saturating_add(seen.on_disk(taken)),
            RoomUse::Frees => seen.reserve / 2,
        };
        seen.has(needed)
    }
    pub(crate) fn set_refusing_for_disk_room(&self, refuse: bool) -> bool {
        let refusing = &self.disk_room.refusing;
        refusing.load(Ordering::Acquire) != refuse
            && refusing.swap(refuse, Ordering::AcqRel) != refuse
    }
    pub(crate) fn wants_a_save_for_room(&self, room_use: RoomUse) -> bool {
        self.check_disk_room(room_use).is_err()
            || room_use == RoomUse::Frees
                && self.disk_room().is_some_and(|seen| {
                    seen.free < seen.reserve / 8 * 5 && seen.log >= WORTH_A_SAVE
                })
    }
    fn to_begin(&self, seen: Seen) -> u64 {
        self.limit(seen)
            .saturating_sub(seen.spare_pages())
            .max(seen.reserve / 8 * 5)
            .max(seen.save().saturating_mul(COPIES_IN_PAGES))
    }
    fn limit(&self, seen: Seen) -> u64 {
        if self.disk_room.refusing.load(Ordering::Acquire) {
            seen.reserve + seen.reserve / MORE_TO_START_AGAIN
        } else {
            seen.reserve
        }
    }
    pub(super) fn take_disk_room(
        &self,
        actions: &[StoreWalAction],
    ) -> Result<Option<RoomTaken>, NoRoom> {
        self.take_disk_room_for_rows(actions.iter().map(bytes_of).sum())
    }
    pub(super) fn take_disk_room_with_preframed(
        &self,
        preframed_bytes: u64,
        actions: &[StoreWalAction],
    ) -> Result<Option<RoomTaken>, NoRoom> {
        let extra: u64 = actions.iter().map(bytes_of).sum();
        self.take_disk_room_for_rows(preframed_bytes.saturating_add(extra))
    }
    pub(crate) fn take_disk_room_for_rows(&self, bytes: u64) -> Result<Option<RoomTaken>, NoRoom> {
        let Some(seen) = self.disk_room() else {
            return Ok(None);
        };
        #[cfg(test)]
        if bytes > 0 && self.disk_room.refuse_rows_for_test.load(Ordering::Acquire) {
            return Err(NoRoom {
                free: 0,
                needed: 1,
                because: None,
            });
        }
        let all = &self.disk_room.taken;
        let before = all.fetch_add(bytes, Ordering::AcqRel);
        let taken = RoomTaken {
            all: Arc::clone(all),
            bytes,
        };
        if bytes > SMALL_WRITE {
            let left_alone = (seen.reserve / 2).max(seen.save());
            let on_disk = seen.on_disk(before.saturating_add(bytes));
            seen.has(left_alone.saturating_add(on_disk))
                .map_err(|no_room| self.explain_no_room(no_room))?;
        }
        Ok(Some(taken))
    }
    pub(crate) fn check_disk_room_for_save(
        &self,
        deferral: super::checkpoint_delta::ReaderDeferral,
        is_copied: impl Fn(&str) -> Option<bool>,
    ) -> Result<(), NoRoom> {
        self.look_at_the_disk_again();
        let Some(seen) = self.disk_room() else {
            return Ok(());
        };
        seen.has((seen.reserve / 8).max(seen.save()))?;
        if deferral == super::checkpoint_delta::ReaderDeferral::Allowed
            || self.whole_file_fits_again(seen)
        {
            return Ok(());
        }
        let mut copies = Vec::new();
        for name in self.list_collections() {
            let reason = match is_copied(&name) {
                Some(false) => None,
                Some(true) => Some("it was asked for"),
                None => self.why_next_save_copies(&name),
            };
            let table = self.btree_indices.read().get(&name).cloned();
            if let (Some(reason), Some(manager), Some(table)) =
                (reason, self.get_collection(&name), table)
            {
                let bytes = self.bytes_of_a_copy(&name, &manager, table);
                copies.push((name, reason, bytes));
            }
        }
        let answer = seen.has_for_copies(copies.iter().map(|(.., bytes)| bytes).sum());
        answer.map_err(|mut no_room| {
            let mut names = Vec::new();
            for (collection, reason, bytes) in copies {
                tracing::warn!(
                    collection,
                    reason,
                    megabytes = bytes >> 20,
                    free_pages_megabytes = seen.pages >> 20,
                    "the disk has no room for a save, which writes this collection again"
                );
                names.push(collection);
            }
            if !names.is_empty() {
                no_room.because = Some(format!(
                    "So many rows changed that this has to be written again as a whole: {}",
                    names.join(", ")
                ));
            }
            no_room
        })
    }
    pub(super) fn disk_has_room_for_copy(
        &self,
        collection: &str,
        manager: &SegmentManager,
        table: &Arc<BTree>,
    ) -> bool {
        self.look_at_the_disk_again();
        self.disk_room().is_none_or(|seen| {
            self.whole_file_fits_again(seen)
                || seen
                    .has_for_copies(self.bytes_of_a_copy(collection, manager, Arc::clone(table)))
                    .is_ok()
        })
    }
    fn whole_file_fits_again(&self, seen: Seen) -> bool {
        let page_count = self.pager.as_ref().and_then(|file| file.page_count().ok());
        page_count.is_some_and(|pages| {
            let file = u64::from(pages) * reddb_file::PAGED_PAGE_SIZE as u64;
            seen.has_for_copies(file.saturating_sub(seen.pages)).is_ok()
        })
    }
    pub(crate) fn why_next_save_copies(&self, collection: &str) -> Option<&'static str> {
        let manager = self.get_collection(collection)?;
        if manager.checkpoint_revisions().is_empty() {
            return None;
        }
        let (rows, has_deferred) = {
            let versions = self.checkpoint_versions.read();
            let version = versions.get(collection);
            let before = version.map_or(&[][..], |v| v.segments.as_slice());
            let Some(rows) = manager.checkpoint_mutations_since(before) else {
                return Some("too many rows changed since the last save");
            };
            (
                rows,
                version.is_some_and(CheckpointVersion::has_deferred_rows),
            )
        };
        if rows.is_empty() {
            return None;
        }
        let excluded = self
            .snapshot_manager
            .get()
            .map(|snapshots| snapshots.checkpoint_excluded_state().1)
            .unwrap_or_default();
        let pending = self.pending_vault_versions.read().clone();
        self.delta_not_ready(
            collection,
            &manager,
            &rows,
            &excluded,
            &pending,
            has_deferred,
        )
    }
    fn bytes_of_a_copy(
        &self,
        collection: &str,
        manager: &SegmentManager,
        table: Arc<BTree>,
    ) -> u64 {
        let mut trees = vec![table];
        if let Some(keys) = self.key_indices.read_recursive().get(collection) {
            trees.extend(keys.trees().cloned());
        }
        let pages: usize = trees
            .iter()
            .map(|tree| match tree.published_owned_pages() {
                Ok(Some(pages)) => pages.len(),
                _ => tree.retired_pages().map_or(0, |pages| pages.len()),
            })
            .sum();
        let rows = manager.count() as u64;
        let removed = manager.backing_removed_count() as u64;
        let bytes = pages as u64 * reddb_file::PAGED_PAGE_SIZE as u64;
        bytes / (rows + removed).max(1) * rows
    }
    pub(crate) fn a_save_makes_disk_room(&self, room_use: RoomUse) -> bool {
        self.disk_room().is_some_and(|seen| {
            if room_use == RoomUse::Frees {
                let after = seen.free.saturating_add(seen.log.min(seen.pages));
                return seen.free >= seen.save() && after >= seen.reserve / 2;
            }
            let after = seen.free.saturating_add(seen.log);
            let pages = seen.pages.saturating_sub(seen.log);
            let enough = self.limit(seen).saturating_sub(pages);
            seen.free >= seen.save()
                && after >= seen.reserve / 8 * 5
                && seen.free.saturating_add(seen.log.min(seen.pages)) >= enough
        })
    }
}

impl Seen {
    fn save(self) -> u64 {
        self.log.saturating_sub(self.pages)
    }
    fn spare_pages(self) -> u64 {
        self.pages.saturating_sub(self.log)
    }
    fn on_disk(self, bytes: u64) -> u64 {
        let pages = bytes.saturating_mul(COPIES_IN_PAGES);
        pages
            .saturating_sub(self.spare_pages())
            .saturating_add(bytes.saturating_mul(self.logs))
    }
    fn has_for_copies(self, bytes: u64) -> Result<(), NoRoom> {
        let on_disk = self.log.saturating_add(bytes).saturating_sub(self.pages);
        self.has(on_disk.saturating_add(self.reserve / 8))
    }
    fn has(self, needed: u64) -> Result<(), NoRoom> {
        if self.free >= needed {
            return Ok(());
        }
        Err(NoRoom {
            free: self.free,
            needed,
            because: None,
        })
    }
}

fn bytes_of(action: &StoreWalAction) -> u64 {
    match action {
        StoreWalAction::UpsertEntityRecord { record, .. } => record.len() as u64 + 64,
        StoreWalAction::BulkUpsertEntityRecords { records, .. } => {
            records.iter().map(|record| record.len() as u64 + 64).sum()
        }
        _ => 0,
    }
}
