//! The answers of reads that are kept in memory for the next equal read.
//!
//! A write finds the answers of its own table by name. It does not look at the
//! answers of other tables, so its cost does not grow with their number.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Instant;

use super::impl_core_result_cache_scopes::ANY_COLLECTION;
use super::RuntimeResultCacheEntry;

/// How many answers about a range of one table a write compares with the row
/// that it changed. The older ones are dropped instead.
const RANGES_COMPARED_MAX: usize = 64;

/// The store knows the changed tables of this many epochs, not of more. A run
/// that ended before them can't prove anything about an answer.
const RUN_AGE_MAX: u64 = 256;

struct Kept {
    entry: RuntimeResultCacheEntry,
    /// Position in `order`.
    turn: u64,
    /// The database file may have a copy of an answer with this key.
    stored: bool,
}

#[derive(Default)]
pub(super) struct KeptAnswers {
    by_key: HashMap<String, Kept>,
    /// Keys from the oldest to the newest.
    order: BTreeMap<u64, String>,
    next_turn: u64,
    /// Keys of the answers that read a table.
    by_table: HashMap<String, HashSet<String>>,
    /// Keys of the answers that wait in memory for the sweeper.
    waiting: HashSet<String>,
    /// The database file may have answers whose tables are not known here.
    pub(super) untracked: bool,
    /// The sweeper writes nothing to the database file before this time.
    pub(super) quiet_until: Option<Instant>,
    /// The sweeper writes the answer with this key to the database file now.
    pub(super) saving: Option<String>,
    /// Epochs, first and last, without a gap: after each of them the answers of
    /// the changed table were removed here. An answer from inside such a run is
    /// therefore still right at the end of the run.
    runs: VecDeque<(u64, u64)>,
}

impl KeptAnswers {
    pub(super) fn new(untracked: bool, epoch: u64) -> Self {
        let mut kept = Self {
            untracked,
            ..Self::default()
        };
        kept.start_at(epoch);
        kept
    }

    pub(super) fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    pub(super) fn get(&self, key: &str) -> Option<&RuntimeResultCacheEntry> {
        self.by_key.get(key).map(|kept| &kept.entry)
    }

    pub(super) fn is_waiting(&self, key: &str) -> bool {
        self.waiting.contains(key)
    }

    pub(super) fn waiting(&self) -> impl Iterator<Item = (&String, &RuntimeResultCacheEntry)> {
        self.waiting
            .iter()
            .filter_map(|key| Some((key, self.get(key)?)))
    }

    /// The last epoch whose table was handled here, 0 for none.
    pub(super) fn handled_epoch(&self) -> u64 {
        self.runs.back().map_or(0, |(_, last)| *last)
    }

    /// Forget the earlier epochs. Only right while no answer is kept.
    pub(super) fn start_at(&mut self, epoch: u64) {
        self.runs.clear();
        if epoch != 0 {
            self.runs.push_back((epoch, epoch));
        }
    }

    /// The last epoch for which the answer is known to be right without asking
    /// the store.
    pub(super) fn epoch_of(&self, entry: &RuntimeResultCacheEntry) -> u64 {
        let epoch = entry.data_epoch;
        // No write removes an answer that may have read every table.
        if entry.scopes.contains(ANY_COLLECTION) {
            return epoch;
        }
        let run = self.runs.partition_point(|(_, last)| *last < epoch);
        match self.runs.get(run) {
            Some((first, last)) if *first <= epoch => *last,
            _ => epoch,
        }
    }

    /// Note that the table of the write with this epoch is handled. `false` if
    /// epochs are missing between it and the last one.
    pub(super) fn handle_epoch(&mut self, epoch: u64) -> bool {
        let previous = self.handled_epoch();
        if epoch == previous {
            return true;
        }
        if epoch < previous {
            self.start_at(epoch);
            return false;
        }
        while self
            .runs
            .front()
            .is_some_and(|(_, last)| last.saturating_add(RUN_AGE_MAX) < epoch)
        {
            self.runs.pop_front();
        }
        match self.runs.back_mut() {
            Some((_, last)) if last.checked_add(1) == Some(epoch) => {
                *last = epoch;
                true
            }
            _ => {
                self.runs.push_back((epoch, epoch));
                previous.checked_add(1) == Some(epoch)
            }
        }
    }

    /// Keep an answer. `stored` says that it came from the database file; any
    /// other waits in memory for the sweeper. Returns how many old answers had
    /// to go.
    pub(super) fn put(
        &mut self,
        key: &str,
        entry: RuntimeResultCacheEntry,
        stored: bool,
        max: usize,
    ) -> u64 {
        if self.is_empty() {
            self.start_at(entry.data_epoch);
        }
        let mut turn = self.next_turn;
        let mut maybe_stored = stored;
        if let Some(old) = self.take(key) {
            turn = old.turn;
            maybe_stored |= old.stored;
        } else {
            self.next_turn += 1;
        }
        for scope in &entry.scopes {
            if let Some(keys) = self.by_table.get_mut(scope) {
                keys.insert(key.to_string());
            } else {
                self.by_table
                    .insert(scope.clone(), HashSet::from([key.to_string()]));
            }
        }
        if !stored {
            self.waiting.insert(key.to_string());
        }
        self.order.insert(turn, key.to_string());
        self.by_key.insert(
            key.to_string(),
            Kept {
                entry,
                turn,
                stored: maybe_stored,
            },
        );

        let mut evicted = 0;
        while self.by_key.len() > max {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            if let Some(old) = self.take(&oldest) {
                self.untracked |= old.stored;
                evicted += 1;
            }
        }
        evicted
    }

    /// The sweeper wrote this answer to the database file.
    pub(super) fn note_stored(&mut self, key: &str) {
        self.waiting.remove(key);
        if let Some(kept) = self.by_key.get_mut(key) {
            kept.stored = true;
        }
    }

    /// The copies in the database file don't count any more. What is kept here
    /// waits for the sweeper again.
    pub(super) fn forget_copies(&mut self) {
        self.untracked = false;
        for (key, kept) in &mut self.by_key {
            kept.stored = false;
            if !self.waiting.contains(key) {
                self.waiting.insert(key.clone());
            }
        }
    }

    fn take(&mut self, key: &str) -> Option<Kept> {
        let kept = self.by_key.remove(key)?;
        self.order.remove(&kept.turn);
        self.waiting.remove(key);
        for scope in &kept.entry.scopes {
            if let Some(keys) = self.by_table.get_mut(scope) {
                keys.remove(key);
                if keys.is_empty() {
                    self.by_table.remove(scope);
                }
            }
        }
        Some(kept)
    }

    pub(super) fn clear(&mut self) {
        self.by_key.clear();
        self.order.clear();
        self.by_table.clear();
        self.waiting.clear();
        self.quiet_until = None;
    }

    /// The newest answers about a range of this table, with the epoch for which
    /// they are right.
    pub(super) fn ranges_of(&self, table: &str) -> Vec<(String, u64)> {
        let mut ranges: Vec<_> = self
            .by_table
            .get(table)
            .into_iter()
            .flatten()
            .filter_map(|key| {
                let kept = self.by_key.get(key)?;
                let range = kept.entry.range.as_ref()?;
                (range.table == table).then_some((kept.turn, key))
            })
            .collect();
        if ranges.len() > RANGES_COMPARED_MAX {
            ranges.sort_unstable_by_key(|(turn, _)| std::cmp::Reverse(*turn));
            ranges.truncate(RANGES_COMPARED_MAX);
        }
        ranges
            .into_iter()
            .map(|(_, key)| (key.clone(), self.epoch_of(&self.by_key[key].entry)))
            .collect()
    }

    /// Remove the answers of this table, except those in `unchanged`, which are
    /// right at `epoch` too. Returns whether an answer was removed, and whether
    /// one of them had its only current copy in the database file.
    pub(super) fn remove_table(
        &mut self,
        table: &str,
        unchanged: &HashSet<String>,
        epoch: u64,
    ) -> (bool, bool) {
        for key in unchanged {
            if let Some(kept) = self.by_key.get_mut(key) {
                kept.entry.data_epoch = epoch;
                // The copy in the database file has an earlier epoch.
                self.waiting.insert(key.clone());
            }
        }
        let changed: Vec<String> = self
            .by_table
            .get(table)
            .into_iter()
            .flatten()
            .filter(|key| !unchanged.contains(*key))
            .cloned()
            .collect();
        let mut durable = false;
        for key in &changed {
            durable |= !self.waiting.contains(key);
            self.take(key);
        }
        (!changed.is_empty(), durable)
    }
}

#[cfg(test)]
impl KeptAnswers {
    pub(super) fn iter(&self) -> impl Iterator<Item = (&String, &RuntimeResultCacheEntry)> {
        self.by_key.iter().map(|(key, kept)| (key, &kept.entry))
    }

    pub(super) fn contains_key(&self, key: &str) -> bool {
        self.by_key.contains_key(key)
    }

    pub(super) fn remove(&mut self, key: &str) -> bool {
        self.take(key).is_some()
    }

    pub(super) fn wait_again(&mut self, key: &str) {
        assert!(self.contains_key(key));
        self.waiting.insert(key.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(tables: &[&str], epoch: u64) -> RuntimeResultCacheEntry {
        RuntimeResultCacheEntry {
            result: crate::runtime::RuntimeQueryResult {
                query: String::new(),
                mode: reddb_rql::modes::QueryMode::Sql,
                statement: "select",
                engine: "runtime-table",
                result: crate::storage::query::unified::UnifiedResult::empty(),
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            },
            cached_at: Instant::now(),
            scopes: tables.iter().map(|table| table.to_string()).collect(),
            range: None,
            data_epoch: epoch,
            l2_ready: std::sync::OnceLock::new(),
        }
    }

    fn about_key(table: &str, epoch: u64) -> RuntimeResultCacheEntry {
        RuntimeResultCacheEntry {
            range: Some(crate::storage::unified::store::ResultCacheRange {
                table: table.to_string(),
                column: "id".to_string(),
                start: 1,
                end: 1,
            }),
            ..answer(&[table], epoch)
        }
    }

    /// All parts must name the same answers.
    fn check(kept: &KeptAnswers) {
        assert_eq!(kept.order.len(), kept.by_key.len());
        for (turn, key) in &kept.order {
            assert_eq!(kept.by_key[key].turn, *turn);
        }
        for (table, keys) in &kept.by_table {
            assert!(!keys.is_empty(), "{table}");
            for key in keys {
                assert!(kept.by_key[key].entry.scopes.contains(table));
            }
        }
        for (key, answer) in &kept.by_key {
            for table in &answer.entry.scopes {
                assert!(kept.by_table[table].contains(key));
            }
        }
        assert!(kept.waiting.iter().all(|key| kept.contains_key(key)));
    }

    #[test]
    fn a_write_removes_the_answers_of_its_table_only() {
        let mut kept = KeptAnswers::new(false, 1);
        kept.put("a", answer(&["a"], 1), false, 10);
        kept.put("b", answer(&["b"], 1), false, 10);
        kept.put("both", answer(&["a", "b"], 1), false, 10);
        kept.put("all", answer(&[ANY_COLLECTION], 1), false, 10);
        check(&kept);

        assert!(kept.handle_epoch(2));
        assert_eq!(
            kept.remove_table("a", &HashSet::new(), 2),
            (true, false),
            "nothing of table a was in the file"
        );
        check(&kept);
        assert!(!kept.contains_key("a") && !kept.contains_key("both"));
        assert_eq!(kept.epoch_of(kept.get("b").unwrap()), 2);
        assert_eq!(
            kept.epoch_of(kept.get("all").unwrap()),
            1,
            "an answer about every table does not outlive a write"
        );
        assert_eq!(kept.remove_table("a", &HashSet::new(), 2), (false, false));

        kept.note_stored("b");
        assert_eq!(kept.remove_table("b", &HashSet::new(), 3), (true, true));
        check(&kept);
    }

    #[test]
    fn an_answer_is_right_until_the_end_of_its_run() {
        let mut kept = KeptAnswers::new(false, 5);
        kept.put("old", answer(&["a"], 5), false, 10);
        assert!(kept.handle_epoch(6));
        assert!(kept.handle_epoch(6), "the same write again");
        // The write with epoch 7 was not seen here.
        assert!(!kept.handle_epoch(8));
        kept.put("new", answer(&["a"], 8), false, 10);
        assert!(kept.handle_epoch(9));
        assert_eq!(kept.epoch_of(kept.get("old").unwrap()), 6);
        assert_eq!(kept.epoch_of(kept.get("new").unwrap()), 9);
        assert_eq!(kept.epoch_of(&answer(&["a"], 7)), 7);
        assert_eq!(kept.epoch_of(&answer(&["a"], 12)), 12);

        // The store can't say any more what changed since the first run.
        assert!(!kept.handle_epoch(9 + RUN_AGE_MAX));
        assert_eq!(kept.runs.len(), 2);
        assert_eq!(kept.epoch_of(kept.get("old").unwrap()), 5);

        // Another database took over.
        assert!(!kept.handle_epoch(3));
        assert_eq!(kept.handled_epoch(), 3);
        assert_eq!(kept.epoch_of(kept.get("new").unwrap()), 8);
    }

    #[test]
    fn a_full_cache_drops_the_oldest_answer() {
        let mut kept = KeptAnswers::new(false, 1);
        for key in ["1", "2", "3"] {
            assert_eq!(kept.put(key, answer(&["a"], 1), false, 3), 0);
        }
        // An answer that is replaced keeps its place.
        assert_eq!(kept.put("1", answer(&["b"], 1), false, 3), 0);
        check(&kept);
        assert_eq!(kept.put("4", answer(&["a"], 1), false, 3), 1);
        check(&kept);
        assert!(!kept.contains_key("1"));
        assert!(!kept.untracked, "the file never had a copy of it");

        kept.note_stored("2");
        assert_eq!(kept.put("5", answer(&["a"], 1), false, 3), 1);
        assert!(kept.untracked, "a copy of it is still in the file");
        assert_eq!(kept.put("6", answer(&["a"], 1), false, 1), 3);
        check(&kept);
        assert_eq!(kept.put("7", answer(&["a"], 1), false, 0), 1 + 1);
        check(&kept);
        assert!(kept.is_empty());
    }

    #[test]
    fn a_write_compares_a_limited_number_of_ranges() {
        let mut kept = KeptAnswers::new(false, 1);
        for key in 0..RANGES_COMPARED_MAX + 10 {
            kept.put(&key.to_string(), about_key("a", 1), false, 1000);
        }
        kept.put("other", about_key("b", 1), false, 1000);
        kept.put("whole", answer(&["a"], 1), false, 1000);
        kept.note_stored("20");
        let ranges = kept.ranges_of("a");
        assert_eq!(ranges.len(), RANGES_COMPARED_MAX);
        assert!(ranges.iter().all(|(_, epoch)| *epoch == 1));
        assert!(ranges.iter().all(|(key, _)| key != "0" && key != "9"));

        let unchanged = ranges.into_iter().map(|(key, _)| key).collect();
        // The epoch 2 is missing, so only the comparison proves epoch 3.
        assert!(!kept.handle_epoch(3));
        assert_eq!(kept.remove_table("a", &unchanged, 3), (true, false));
        check(&kept);
        assert_eq!(kept.by_table["a"].len(), RANGES_COMPARED_MAX);
        assert_eq!(kept.epoch_of(kept.get("20").unwrap()), 3);
        assert!(kept.is_waiting("20"), "its copy in the file is old");
        assert_eq!(kept.epoch_of(kept.get("other").unwrap()), 1);

        kept.note_stored("other");
        kept.untracked = true;
        kept.forget_copies();
        check(&kept);
        assert!(!kept.untracked);
        assert!(kept.by_key.values().all(|kept| !kept.stored));
        assert_eq!(kept.waiting.len(), kept.by_key.len());
    }
}
