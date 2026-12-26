//! Reads the log ahead of the start that applies it.
//!
//! One thread did everything, a row at a time: 400 MB of log took 13 seconds
//! on one busy core. Now a thread reads the log and prepares its rows, on all
//! cores, while the start applies what is ready. With one core the start does
//! both itself, a little at a time: two threads would only take turns.
//!
//! - A commit counts only once all of it was read and its checksum is right,
//!   also if its rows lie in several collections.
//! - Rows of one collection are applied in the order of the log.
//! - Rows of different collections are applied at the same time, if they don't
//!   refer to each other. At each change of a definition all of them wait, so
//!   that a name that is used again never gets rows of the collection that had
//!   it before.

use super::super::checkpoint_wal::CheckpointWalBatch;
use super::*;
use crate::storage::wal::reader::WalIterator;
use rayon::prelude::*;
use reddb_engine::storage::resident_store::LoggedRow;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::mpsc::Sender;

/// Log that is read and not yet applied.
const AHEAD_WINDOWS: u64 = 4;

/// Many rows at a time are worth the way to the other cores. A core alone
/// applies rows soon after it has read them.
const WINDOW_BYTES: u64 = 1024 * 1024;
const WINDOW_BYTES_MIN: u64 = 256 * 1024;
const WINDOW_BYTES_ALONE: u64 = 64 * 1024;

/// One part in so many of the memory for rows is for log that waits. A small
/// row takes several times its bytes in the log.
pub(super) const WAITING_SHARE: u64 = 128;

#[cfg(test)]
thread_local! {
    /// Whether the start works alone, instead of what [`Room::of`] finds.
    pub(super) static ALONE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    /// The most bytes of log that waited in the last start of this thread.
    pub(super) static MOST_WAITING: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How a start works through the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Room {
    /// The start reads the log itself, on one core.
    pub(super) alone: bool,
    pub(super) window_bytes: u64,
}

impl Room {
    /// The memory decides how much log may wait. If that is too little to keep
    /// several cores busy, the start works alone.
    pub(super) fn of(resident_memory_bytes_max: Option<u64>) -> Self {
        let room = Self::on(rayon::current_num_threads(), resident_memory_bytes_max);
        #[cfg(test)]
        if let Some(alone) = ALONE.get() {
            return Self {
                alone,
                window_bytes: if alone {
                    WINDOW_BYTES_ALONE
                } else {
                    WINDOW_BYTES
                },
            };
        }
        room
    }

    pub(super) fn on(cores: usize, resident_memory_bytes_max: Option<u64>) -> Self {
        // One more window is being applied, and the last commit of a window
        // may reach into the next one.
        let window_bytes = resident_memory_bytes_max.map_or(WINDOW_BYTES, |bytes| {
            (bytes / WAITING_SHARE / (AHEAD_WINDOWS + 2)).min(WINDOW_BYTES)
        });
        if cores == 1 || window_bytes < WINDOW_BYTES_MIN {
            Self {
                alone: true,
                window_bytes: WINDOW_BYTES_ALONE,
            }
        } else {
            Self {
                alone: false,
                window_bytes,
            }
        }
    }
}

pub(super) enum Event {
    /// Any record that has no row changes.
    Record(WalRecord),
    Window(Window),
    /// Everything before `lsn` was read.
    End {
        lsn: u64,
        /// The log ends inside a write, and whether nothing acted on that yet.
        torn: Option<io::Result<bool>>,
    },
}

/// Actions of one or more commits that follow each other, or a part of a
/// single large commit.
pub(super) struct Window {
    pub(super) references: Vec<CheckpointWalBatch>,
    pub(super) max_tx_id: u64,
    pub(super) actions: Vec<LoggedAction>,
    /// Behind the last commit that has an action here.
    pub(super) resume_lsn: u64,
}

pub(super) struct LoggedAction {
    pub(super) action: StoreWalAction,
    pub(super) bytes: u64,
    rows: Option<LoggedRows>,
}

impl LoggedAction {
    /// Whether it has so many bytes of rows that the start has to make room in
    /// memory between them.
    pub(super) fn is_large(&self, window_bytes: u64) -> bool {
        self.bytes > window_bytes
            && matches!(self.action, StoreWalAction::BulkUpsertEntityRecords { .. })
    }

    pub(super) fn changes_only_rows(&self) -> bool {
        changed_rows_of(&self.action).is_some()
    }
}

/// The collection of an action that changes only rows of it.
fn changed_rows_of(action: &StoreWalAction) -> Option<&str> {
    match action {
        StoreWalAction::UpsertEntityRecord { collection, .. }
        | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
        | StoreWalAction::DeleteEntityRecord { collection, .. }
        | StoreWalAction::BulkStampXmax { collection, .. }
        | StoreWalAction::BulkDeleteEntityRecords { collection, .. } => Some(collection),
        StoreWalAction::CreateCollection { .. }
        | StoreWalAction::DropCollection { .. }
        | StoreWalAction::RefreshCollection { .. }
        | StoreWalAction::SetAuxMetadata { .. } => None,
    }
}

fn failed(error: StoreError) -> io::Error {
    io::Error::other(format!("failed to replay store wal action: {error}"))
}

/// What the thread that reads and the start that applies tell each other.
pub(super) struct Ahead {
    /// The bytes of log that are read and not applied. `None` once nobody
    /// applies any more.
    taken: parking_lot::Mutex<Option<u64>>,
    freed: parking_lot::Condvar,
    /// Held while the log or the saved rows are read. The start holds it while
    /// it changes them.
    reading: parking_lot::Mutex<()>,
    /// Where the log ended before the start wrote to it.
    end: AtomicU64,
    /// The most that `taken` was.
    #[cfg(test)]
    pub(super) most: AtomicU64,
}

impl Ahead {
    pub(super) fn new() -> Self {
        Self {
            taken: parking_lot::Mutex::new(Some(0)),
            freed: parking_lot::Condvar::new(),
            reading: parking_lot::Mutex::new(()),
            end: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            most: AtomicU64::new(0),
        }
    }

    pub(super) fn pause(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.reading.lock()
    }

    /// The start is about to write behind `end`. Call it during a
    /// [`Self::pause`].
    pub(super) fn read_only_up_to(&self, end: u64) {
        self.end.store(end, Ordering::Release);
    }

    /// Wait until the start has applied enough of what was read. False if it
    /// has failed.
    fn wait_for_room(&self, window_bytes: u64) -> bool {
        let mut taken = self.taken.lock();
        while taken.is_some_and(|taken| is_enough(taken, window_bytes)) {
            self.freed.wait(&mut taken);
        }
        taken.is_some()
    }

    fn take(&self, bytes: u64) {
        if let Some(taken) = self.taken.lock().as_mut() {
            *taken += bytes;
            #[cfg(test)]
            self.most.fetch_max(*taken, Ordering::Relaxed);
        }
    }

    pub(super) fn applied(&self, bytes: u64) {
        if let Some(taken) = self.taken.lock().as_mut() {
            *taken = taken.saturating_sub(bytes);
        }
        self.freed.notify_all();
    }
}

/// Whether so much log waits that the reader waits too.
pub(super) fn is_enough(taken: u64, window_bytes: u64) -> bool {
    taken > AHEAD_WINDOWS * window_bytes
}

/// Ends the reading however the start leaves the log.
pub(super) struct StopReading<'a>(pub(super) &'a Ahead);

impl Drop for StopReading<'_> {
    fn drop(&mut self) {
        *self.0.taken.lock() = None;
        self.0.freed.notify_all();
    }
}

pub(super) struct LogReader<'a> {
    pub(super) store: &'a UnifiedStore,
    pub(super) wal_path: &'a Path,
    /// Of the log that the references name; none are kept without it.
    pub(super) generation: Option<&'a AtomicU64>,
    pub(super) room: Room,
    pub(super) ahead: &'a Ahead,
    /// Each event with the bytes to give back once it is applied.
    pub(super) events: Sender<io::Result<(Event, u64)>>,
    pub(super) records: WalIterator,
    pub(super) progress: Progress,
}

#[derive(Default)]
pub(super) struct Progress {
    waiting: Waiting,
    large: Option<Large>,
    known_end: Option<u64>,
}

/// Commits that wait for more to fill a window.
#[derive(Default)]
struct Waiting {
    references: Vec<CheckpointWalBatch>,
    max_tx_id: u64,
    payloads: Vec<Vec<u8>>,
    bytes: u64,
    resume_lsn: u64,
}

/// The rest of a commit with more than a window of rows. It is in memory as a
/// whole. Its rows are prepared a part at a time, so that they are not there
/// twice.
struct Large {
    tx_id: u64,
    references: Vec<CheckpointWalBatch>,
    payloads: std::vec::IntoIter<Vec<u8>>,
    next_lsn: u64,
}

impl LogReader<'_> {
    /// Read everything, as far ahead of the start as there is room.
    pub(super) fn read(mut self) {
        while self.ahead.wait_for_room(self.room.window_bytes) && self.step() {}
    }

    /// Read a little more. False at the end, which is an event too.
    pub(super) fn step(&mut self) -> bool {
        match self.read_on() {
            Ok(more) => more,
            Err(error) => {
                let _ = self.events.send(Err(error));
                false
            }
        }
    }

    /// Nobody receives it only after the start has failed.
    fn send(&self, event: Event, bytes: u64) {
        let _ = self.events.send(Ok((event, bytes)));
    }

    /// The next record with its position, or the end of the log.
    fn next(&mut self) -> io::Result<ControlFlow<Event, (u64, WalRecord)>> {
        let _reading = self.ahead.pause();
        let records = &mut self.records;
        let end = self.ahead.end.load(Ordering::Acquire);
        if end != self.progress.known_end.unwrap_or(u64::MAX) {
            // An unfinished write was cut off there, and there are new records
            // behind it. Forget what was read of the file in advance.
            self.progress.known_end = Some(end);
            let position = records.next_record_lsn();
            *records = WalReader::open_at(self.wal_path, position)?.iter_until(end);
        }
        let torn = match records.next() {
            Some(Ok(record)) => return Ok(ControlFlow::Continue(record)),
            Some(Err(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
                Some(records.incomplete_frame_is_written_before_its_effects())
            }
            Some(Err(error)) => return Err(error),
            None => None,
        };
        let lsn = records.next_record_lsn();
        Ok(ControlFlow::Break(Event::End { lsn, torn }))
    }

    fn read_on(&mut self) -> io::Result<bool> {
        if let Some(large) = self.progress.large.take() {
            self.progress.large = self.send_part(large)?;
            return Ok(true);
        }
        let (lsn, record) = match self.next() {
            Ok(ControlFlow::Continue(record)) => record,
            Ok(ControlFlow::Break(end)) => {
                self.send_waiting()?;
                self.send(end, 0);
                return Ok(false);
            }
            Err(error) => {
                self.send_waiting()?;
                return Err(error);
            }
        };
        let next_lsn = self.records.next_record_lsn();
        let bytes = next_lsn.saturating_sub(lsn);
        match record {
            WalRecord::TxCommitBatch { tx_id, actions } => {
                // The iterator advances only after a complete frame passes its CRC.
                let references = self.generation.map(|generation| {
                    CheckpointWalBatch::replayed(
                        lsn..next_lsn,
                        &actions,
                        generation.load(Ordering::Acquire),
                    )
                });
                if bytes > self.room.window_bytes {
                    self.send_waiting()?;
                    self.progress.large = Some(Large {
                        tx_id,
                        references: references.into_iter().collect(),
                        payloads: actions.into_iter(),
                        next_lsn,
                    });
                    return Ok(true);
                }
                let waiting = &mut self.progress.waiting;
                waiting.references.extend(references);
                waiting.max_tx_id = waiting.max_tx_id.max(tx_id);
                waiting.payloads.extend(actions);
                waiting.bytes += bytes;
                waiting.resume_lsn = next_lsn;
                if waiting.bytes >= self.room.window_bytes {
                    self.send_waiting()?;
                }
            }
            // The start has no use for them. Page images are the pager's (gh-478).
            WalRecord::Checkpoint { .. } | WalRecord::FullPageImage { .. } => {}
            record => {
                self.send_waiting()?;
                self.ahead.take(bytes);
                self.send(Event::Record(record), bytes);
            }
        }
        Ok(true)
    }

    fn send_waiting(&mut self) -> io::Result<()> {
        let Waiting {
            references,
            max_tx_id,
            payloads,
            bytes,
            resume_lsn,
        } = std::mem::take(&mut self.progress.waiting);
        if bytes == 0 {
            return Ok(());
        }
        self.ahead.take(bytes);
        let window = Window {
            references,
            max_tx_id,
            actions: self.prepare(payloads)?,
            resume_lsn,
        };
        self.send(Event::Window(window), bytes);
        Ok(())
    }

    /// Send the next window of a large commit, and give back what is left.
    fn send_part(&self, mut large: Large) -> io::Result<Option<Large>> {
        let (mut part, mut bytes) = (Vec::new(), 0);
        while bytes < self.room.window_bytes {
            let Some(payload) = large.payloads.next() else {
                break;
            };
            bytes += payload.len() as u64;
            part.push(payload);
        }
        self.ahead.take(bytes);
        let window = Window {
            references: std::mem::take(&mut large.references),
            max_tx_id: large.tx_id,
            actions: self.prepare(part)?,
            resume_lsn: large.next_lsn,
        };
        self.send(Event::Window(window), bytes);
        Ok((large.payloads.len() > 0).then_some(large))
    }

    fn prepare(&self, payloads: Vec<Vec<u8>>) -> io::Result<Vec<LoggedAction>> {
        let _reading = self.ahead.pause();
        let store = self.store;
        let Room {
            alone,
            window_bytes,
        } = self.room;
        let prepare = |payload: Vec<u8>| -> io::Result<LoggedAction> {
            let mut logged = LoggedAction {
                action: StoreWalAction::decode(&payload)?,
                bytes: payload.len() as u64,
                rows: None,
            };
            if !logged.is_large(window_bytes) {
                logged.rows = match &logged.action {
                    StoreWalAction::UpsertEntityRecord { collection, record } => {
                        read_rows(store, collection, std::slice::from_ref(record), alone)?
                    }
                    StoreWalAction::BulkUpsertEntityRecords {
                        collection,
                        records,
                    } => read_rows(store, collection, records, alone)?,
                    _ => None,
                };
            }
            Ok(logged)
        };
        if alone {
            return payloads.into_iter().map(prepare).collect();
        }
        payloads
            .into_par_iter()
            .with_min_len(16)
            .map(prepare)
            .collect()
    }
}

struct LoggedRows {
    manager: Arc<SegmentManager>,
    rows: Vec<LoggedRow>,
}

/// `None` for a collection that is not there yet: an action before this one,
/// and not applied, creates it.
fn read_rows(
    store: &UnifiedStore,
    collection: &str,
    records: &[Vec<u8>],
    alone: bool,
) -> io::Result<Option<LoggedRows>> {
    let Some(manager) = store.get_collection(collection) else {
        return Ok(None);
    };
    let version = store.format_version();
    let read = |record: &Vec<u8>| LoggedRow::read(&manager, record, version);
    let rows: Result<Vec<_>, _> = if alone {
        records.iter().map(read).collect()
    } else {
        records.par_iter().with_min_len(64).map(read).collect()
    };
    let rows = rows.map_err(failed)?;
    Ok(Some(LoggedRows { manager, rows }))
}

impl LoggedRows {
    fn apply(self, store: &UnifiedStore, collection: &str) -> Result<(), StoreError> {
        for row in self.rows {
            store
                .resident
                .apply_logged_row(collection, &self.manager, row)?;
        }
        Ok(())
    }
}

/// Keep the rows for a sparse edit of the next checkpoint, which then need not
/// build a whole tree again. They come from complete commits.
fn remember(store: &UnifiedStore, actions: Vec<StoreWalAction>) {
    for action in actions {
        store.remember_checkpoint_rows(vec![action], Default::default());
    }
}

/// Apply an action that changes more than rows.
pub(super) fn apply_definition(store: &UnifiedStore, action: StoreWalAction) -> io::Result<()> {
    store
        .apply_replayed_action(&action, false)
        .map_err(failed)?;
    remember(store, vec![action]);
    Ok(())
}

/// Rows of a large action, a window at a time. `applied` hears the bytes
/// of the last ones, and answers whether all rows so far are saved.
pub(super) fn apply_large(
    store: &UnifiedStore,
    action: StoreWalAction,
    room: Room,
    mut applied: impl FnMut(u64) -> io::Result<bool>,
) -> io::Result<()> {
    store
        .forget_sketch_changes_before(&action)
        .map_err(failed)?;
    let StoreWalAction::BulkUpsertEntityRecords {
        collection,
        mut records,
    } = action
    else {
        return Err(io::Error::other("an action without many rows"));
    };
    store
        .create_collection_in_memory(&collection)
        .map_err(failed)?;
    let (mut end, mut saved) = (0, 0);
    while end < records.len() {
        let (begin, mut bytes) = (end, 0);
        while end < records.len() && bytes < room.window_bytes {
            bytes += records[end].len() as u64;
            end += 1;
        }
        let rows = read_rows(store, &collection, &records[begin..end], room.alone)?
            .ok_or_else(|| failed(StoreError::CollectionNotFound(collection.clone())))?;
        rows.apply(store, &collection).map_err(failed)?;
        if applied(bytes)? {
            saved = end;
        }
    }
    if saved < records.len() {
        let records = records.split_off(saved);
        remember(
            store,
            vec![StoreWalAction::BulkUpsertEntityRecords {
                collection,
                records,
            }],
        );
    }
    Ok(())
}

enum Change {
    Rows(LoggedRows),
    Action(StoreWalAction),
}

impl Change {
    fn apply(self, store: &UnifiedStore, collection: &str) -> Result<(), StoreError> {
        match self {
            Self::Rows(rows) => rows.apply(store, collection),
            Self::Action(action) => store.apply_replayed_action(&action, false),
        }
    }
}

/// Apply actions that only change rows.
pub(super) fn apply_changes(
    store: &UnifiedStore,
    actions: Vec<LoggedAction>,
    alone: bool,
) -> io::Result<()> {
    if actions.is_empty() {
        return Ok(());
    }
    let mut independent = store.resident.collections_are_independent();
    let mut changes: Vec<(String, Change)> = Vec::with_capacity(actions.len());
    // A deletion is remembered as logged only once it is applied.
    let (mut images, mut deletions) = (Vec::new(), Vec::new());
    for LoggedAction { action, rows, .. } in actions {
        store
            .forget_sketch_changes_before(&action)
            .map_err(failed)?;
        let Some(collection) = changed_rows_of(&action).map(str::to_owned) else {
            return Err(io::Error::other("an action that changes more than rows"));
        };
        // Not those of a collection that was made again since.
        let rows = rows.filter(|rows| {
            store
                .get_collection(&collection)
                .is_some_and(|manager| Arc::ptr_eq(&manager, &rows.manager))
        });
        let is_image = matches!(
            action,
            StoreWalAction::UpsertEntityRecord { .. }
                | StoreWalAction::BulkUpsertEntityRecords { .. }
        );
        let change = match rows {
            Some(rows) => {
                independent &= !rows.rows.iter().any(LoggedRow::refers_to_others);
                Change::Rows(rows)
            }
            None => {
                independent &= !is_image;
                Change::Action(action.clone())
            }
        };
        if is_image {
            images.push(action);
        } else {
            deletions.push(action);
        }
        changes.push((collection, change));
    }
    let in_order = |changes: Vec<(String, Change)>| {
        changes
            .into_iter()
            .try_for_each(|(collection, change)| change.apply(store, &collection))
    };
    let applied = if alone {
        let applied = in_order(changes);
        remember(store, images);
        applied
    } else {
        let apply = || {
            if independent {
                apply_by_collection(store, changes)
            } else {
                in_order(changes)
            }
        };
        rayon::join(apply, || remember(store, images)).0
    };
    applied.map_err(failed)?;
    remember(store, deletions);
    Ok(())
}

fn apply_by_collection(
    store: &UnifiedStore,
    changes: Vec<(String, Change)>,
) -> Result<(), StoreError> {
    let mut by_collection: HashMap<String, Vec<Change>> = HashMap::new();
    for (collection, change) in changes {
        by_collection.entry(collection).or_default().push(change);
    }
    by_collection
        .into_par_iter()
        .try_for_each(|(collection, changes)| {
            changes
                .into_iter()
                .try_for_each(|change| change.apply(store, &collection))
        })
}
