//! The tags of a series by its number.
//!
//! A stored point keeps the number of its series, and the list of series has
//! the tags. That list has no index by number, so one walk notes where the row
//! of each series is, and keeps the tags. Walking it for each point made a
//! dashboard query over some ten thousand points take minutes.
use super::*;
use crate::storage::unified::UnifiedStore;
use crate::storage::SegmentManager;

type Tags = HashMap<String, String>;

/// The tags of so many series stay in memory. The other ones are read by the
/// place of their row, which costs one point read and no walk.
#[cfg(not(test))]
const KEPT_SERIES_MAX: usize = 128 * 1024;
#[cfg(test)]
const KEPT_SERIES_MAX: usize = 256;

#[cfg(test)]
thread_local! {
    pub(super) static WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Changes with every change of the list of series.
type Stamp = (usize, Vec<(u64, u64)>, u64);

fn stamp_of(manager: &Arc<SegmentManager>) -> Stamp {
    // In this order: a checkpoint empties the list in memory first and then
    // raises the number, both under one lock.
    let in_memory = manager.checkpoint_revisions();
    let saved = manager.backing_revision();
    (Arc::as_ptr(manager) as usize, in_memory, saved)
}

/// Stored in [`UnifiedStore`], for all threads.
#[derive(Default)]
pub(crate) struct SeriesTags {
    stamp: Stamp,
    collections: HashMap<String, SeriesOfCollection>,
    /// The number of tags in all collections.
    kept: usize,
}

#[derive(Default)]
struct SeriesOfCollection {
    /// Every series and the row with its tags, in the order of the numbers.
    places: Vec<(u64, EntityId)>,
    tags: HashMap<u64, Tags>,
}

impl SeriesOfCollection {
    fn place(&self, series_id: u64) -> Option<EntityId> {
        let at = self.places.binary_search_by_key(&series_id, |(id, _)| *id);
        at.ok().map(|at| self.places[at].1)
    }
}

impl SeriesTags {
    fn keep(&mut self, collection: &str, series_id: u64, tags: Tags) {
        if self.kept >= KEPT_SERIES_MAX {
            for series in self.collections.values_mut() {
                series.tags = HashMap::new();
            }
            self.kept = 0;
        }
        if let Some(series) = self.collections.get_mut(collection) {
            self.kept += usize::from(series.tags.insert(series_id, tags).is_none());
        }
    }
}

/// The tags of a stored point, which keeps only the number of its series.
/// `None` when that series is not known.
pub(crate) fn kept_series_tags(
    store: &UnifiedStore,
    collection: &str,
    series_id: u64,
) -> Option<Tags> {
    let manager = store.get_collection(TIMESERIES_SERIES_COLLECTION)?;
    let known = {
        let kept = store.timeseries_series_tags.read();
        let current = kept.stamp == stamp_of(&manager);
        match kept.collections.get(collection).filter(|_| current) {
            Some(series) => match series.tags.get(&series_id) {
                Some(tags) => return Some(tags.clone()),
                None => Some((kept.stamp.clone(), series.place(series_id)?)),
            },
            None => None,
        }
    };
    let (stamp, place) = match known {
        Some(known) => known,
        None => {
            let mut kept = store.timeseries_series_tags.write();
            // Sampled before the walk: a series that comes during it changes
            // the stamp.
            let stamp = stamp_of(&manager);
            if kept.stamp != stamp {
                *kept = SeriesTags {
                    stamp: stamp.clone(),
                    ..SeriesTags::default()
                };
            }
            if !kept.collections.contains_key(collection) {
                let room = KEPT_SERIES_MAX.saturating_sub(kept.kept);
                let series = read_list(&manager, collection, room)?;
                kept.kept += series.tags.len();
                kept.collections.insert(collection.to_string(), series);
            }
            let series = kept.collections.get(collection)?;
            if let Some(tags) = series.tags.get(&series_id) {
                return Some(tags.clone());
            }
            (stamp, series.place(series_id)?)
        }
    };
    // Without a lock, so that other queries don't wait for the disk.
    let entity = manager.try_get(place, usize::MAX).ok()??;
    let tags = tags_of(entity.data.as_row()?)?;
    let mut kept = store.timeseries_series_tags.write();
    if kept.stamp == stamp {
        kept.keep(collection, series_id, tags.clone());
    }
    Some(tags)
}

fn tags_of(row: &crate::storage::RowData) -> Option<Tags> {
    row.get_field("tags").and_then(encoded_tags_from_value)
}

/// The places of all series of a collection, and the tags of `room` of them.
fn read_list(
    manager: &SegmentManager,
    collection: &str,
    room: usize,
) -> Option<SeriesOfCollection> {
    #[cfg(test)]
    WALKS.with(|walks| walks.set(walks.get() + 1));
    let mut series = SeriesOfCollection::default();
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            if row_text(row, "collection") == Some(collection) {
                if let Some(series_id) = row_u64(row, "series_id") {
                    series.places.push((series_id, entity.id));
                    if series.tags.len() < room {
                        if let Some(tags) = tags_of(row) {
                            series.tags.insert(series_id, tags);
                        }
                    }
                }
            }
            true
        })
        .ok()?;
    series.places.sort_unstable();
    series.places.dedup_by_key(|(series_id, _)| *series_id);
    Some(series)
}

/// The list before a new series is added to it. The caller holds
/// `vault_publication_lock` until [`NewSeries::added`], so nobody else changes
/// the list in between.
pub(super) struct NewSeries<'a> {
    store: &'a UnifiedStore,
    manager: &'a Arc<SegmentManager>,
    before: Stamp,
}

impl<'a> NewSeries<'a> {
    pub(super) fn before(store: &'a UnifiedStore, manager: &'a Arc<SegmentManager>) -> Self {
        Self {
            store,
            manager,
            before: stamp_of(manager),
        }
    }

    /// What is kept stays right with the new series in it. Without this, each
    /// new series would make the queries that run read the list again.
    pub(super) fn added(self, collection: &str, series_id: u64, place: EntityId, tags: &Tags) {
        let mut kept = self.store.timeseries_series_tags.write();
        if kept.stamp != self.before {
            return;
        }
        kept.stamp = stamp_of(self.manager);
        let Some(series) = kept.collections.get_mut(collection) else {
            return;
        };
        let at = series.places.partition_point(|(id, _)| *id < series_id);
        series.places.insert(at, (series_id, place));
        // As it is read from the list, where the tags are stored as JSON.
        if let Some(tags) = encoded_tags_from_value(&encoded_timeseries_tags_value(tags)) {
            kept.keep(collection, series_id, tags);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::profile::StorageDeployPreset;

    const START: u64 = 1_796_601_600_000_000_000;

    fn exec(runtime: &RedDBRuntime, sql: &str) -> Vec<Vec<String>> {
        let result = runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(200)]));
        let row = |record: &crate::storage::query::unified::UnifiedRecord| {
            ["people", "tags"]
                .iter()
                .filter_map(|column| record.get(column))
                .map(|value| match value {
                    Value::Json(json) => String::from_utf8_lossy(json).into_owned(),
                    value => value.to_string(),
                })
                .collect()
        };
        result.result.records.iter().map(row).collect()
    }

    fn add(runtime: &RedDBRuntime, table: &str, points: std::ops::Range<u64>, session: &str) {
        let rows: Vec<_> = points
            .map(|point| {
                let time = START + point * 1_000_000_000;
                format!(
                    r#"('people', {point}, {{"instance_id":"i1","session_id":"{session}{}"}}, {time})"#,
                    point / 5
                )
            })
            .collect();
        for rows in rows.chunks(500) {
            let rows = rows.join(", ");
            let sql = format!("INSERT INTO {table} (metric, value, tags, timestamp) VALUES {rows}");
            exec(runtime, &sql);
        }
    }

    fn dashboard(table: &str) -> String {
        format!(
            "SELECT timestamp AS ts, value AS people, tags FROM {table} WHERE metric = 'people' \
             AND tags.instance_id = 'i1' AND timestamp >= {START} \
             ORDER BY timestamp DESC LIMIT 12000"
        )
    }

    /// The rows of the answer and how often the list of series was walked.
    fn ask(runtime: &RedDBRuntime, sql: &str) -> (Vec<Vec<String>>, u64) {
        let before = WALKS.with(std::cell::Cell::get);
        let rows = exec(runtime, sql);
        (rows, WALKS.with(std::cell::Cell::get) - before)
    }

    fn check(rows: &[Vec<String>], points: u64, session: &str) {
        assert_eq!(rows.len() as u64, points);
        for (row, point) in rows.iter().zip((0..points).rev()) {
            let wanted = format!("\"{session}{}\"", point / 5);
            assert!(row[1].contains(&wanted), "{point}: {row:?}");
        }
    }

    fn open(directory: &tempfile::TempDir, on_disk: bool) -> RedDBRuntime {
        let options = crate::RedDBOptions::persistent(directory.path().join("tags.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile");
        let open = || RedDBRuntime::with_options(options);
        if on_disk {
            crate::storage::RedDB::with_disk_residency_for_qualification(open)
        } else {
            open()
        }
        .expect("open")
    }

    /// 2,000 points of 400 series: more than are kept.
    #[test]
    fn a_query_walks_the_list_of_series_once_and_not_for_every_point() {
        for on_disk in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let mut runtime = open(&directory, on_disk);
            exec(&runtime, "CREATE TIMESERIES seen");
            add(&runtime, "seen", 0..2_000, "s");
            for state in ["new", "saved", "opened again"] {
                match state {
                    "saved" => runtime.checkpoint().expect("checkpoint"),
                    "opened again" => {
                        drop(runtime);
                        runtime = open(&directory, on_disk);
                    }
                    _ => {}
                }
                let (rows, walks) = ask(&runtime, &dashboard("seen"));
                check(&rows, 2_000, "s");
                assert!(walks <= 1, "{state}, on disk {on_disk}: {walks} walks");
                let one = "SELECT value AS people, tags FROM seen WHERE tags.session_id = 's7'";
                let (rows, walks) = ask(&runtime, one);
                assert_eq!(rows.len(), 5, "{state}");
                assert!(walks == 0, "{state}, on disk {on_disk}: {walks} walks");
                let store = runtime.db().store();
                let list = store.get_collection(TIMESERIES_SERIES_COLLECTION);
                let saved = on_disk && state != "new";
                assert!(!saved || list.expect("list").has_backing(), "{state}");
            }
            // Now a part of the list is on disk and a part only in memory.
            add(&runtime, "seen", 2_000..2_100, "s");
            let (rows, walks) = ask(&runtime, &dashboard("seen"));
            check(&rows, 2_100, "s");
            assert!(walks <= 1, "more points, on disk {on_disk}: {walks} walks");
        }
    }

    #[test]
    fn new_series_are_found_without_reading_the_list_again() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        exec(&runtime, "CREATE TIMESERIES seen");
        add(&runtime, "seen", 0..50, "s");
        check(&ask(&runtime, &dashboard("seen")).0, 50, "s");
        let mut walks = 0;
        for points in (50..250).step_by(5) {
            add(&runtime, "seen", points..points + 5, "s");
            let (rows, walked) = ask(&runtime, &dashboard("seen"));
            check(&rows, points + 5, "s");
            walks += walked;
        }
        assert_eq!(walks, 0);
    }

    #[test]
    fn new_series_are_written_without_reading_the_list_again() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, true);
        exec(&runtime, "CREATE TIMESERIES seen");
        add(&runtime, "seen", 0..5, "s");
        let before = WALKS.with(std::cell::Cell::get);
        add(&runtime, "seen", 5..1_500, "s");
        assert_eq!(WALKS.with(std::cell::Cell::get), before);
        // A save changes where the list is, so it is read once more.
        runtime.checkpoint().expect("checkpoint");
        add(&runtime, "seen", 1_500..3_000, "s");
        assert!(WALKS.with(std::cell::Cell::get) <= before + 1);
        check(&ask(&runtime, &dashboard("seen")).0, 3_000, "s");
    }

    /// The limit and the series are both saved, and then only on disk.
    #[test]
    fn the_limit_of_series_stays_after_a_save() {
        for key in [
            "storage.time_series.max_series_per_collection",
            "storage.time_series.collections.seen.max_series",
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let mut runtime = open(&directory, true);
            exec(&runtime, "CREATE TIMESERIES seen");
            exec(&runtime, &format!("SET CONFIG {key} = 2"));
            add(&runtime, "seen", 0..10, "s");
            for state in ["new", "saved", "opened again"] {
                match state {
                    "saved" => runtime.checkpoint().expect("checkpoint"),
                    "opened again" => {
                        drop(runtime);
                        runtime = open(&directory, true);
                    }
                    _ => {}
                }
                let time = START + 10_000_000_000;
                let third = format!(
                    r#"INSERT INTO seen (metric, value, tags, timestamp)
                       VALUES ('people', 1, {{"session_id":"third"}}, {time})"#
                );
                let error = runtime.execute_query(&third).expect_err(state);
                assert!(error.to_string().contains("ceiling of 2"), "{key}: {error}");
                // Sets of tags that exist already are welcome.
                add(&runtime, "seen", 0..10, "s");
            }
            exec(&runtime, &format!("SET CONFIG {key} = 3"));
            add(&runtime, "seen", 10..15, "s");
        }
    }

    #[test]
    fn a_table_made_again_does_not_show_the_old_tags() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        exec(&runtime, "CREATE TIMESERIES other");
        add(&runtime, "other", 0..100, "o");
        for session in ["a", "b"] {
            exec(&runtime, "CREATE TIMESERIES seen");
            add(&runtime, "seen", 0..100, session);
            check(&ask(&runtime, &dashboard("seen")).0, 100, session);
            check(&ask(&runtime, &dashboard("other")).0, 100, "o");
            exec(&runtime, "DROP TIMESERIES seen");
        }
    }

    /// A point whose series is gone has no tags, and that is known at once.
    #[test]
    fn a_series_that_is_gone_is_looked_for_once() {
        let store = UnifiedStore::new();
        let tags = Tags::from([("host".to_string(), "a".to_string())]);
        assert_eq!(kept_series_tags(&store, "cpu", 0), None);
        let id = intern_timeseries_series(&store, "cpu", "busy", &tags).expect("series");
        let before = WALKS.with(std::cell::Cell::get);
        for _ in 0..10 {
            assert_eq!(kept_series_tags(&store, "cpu", id), Some(tags.clone()));
            assert_eq!(kept_series_tags(&store, "cpu", id + 1), None);
            assert_eq!(kept_series_tags(&store, "net", id), None);
        }
        assert!(WALKS.with(std::cell::Cell::get) - before <= 2);
        remove_timeseries_series_dictionary(&store, "cpu");
        assert_eq!(kept_series_tags(&store, "cpu", id), None);
    }

    #[test]
    fn series_that_come_during_queries_never_lose_their_tags() {
        let store = UnifiedStore::new();
        std::thread::scope(|scope| {
            for writer in 0..2 {
                let store = &store;
                scope.spawn(move || {
                    for number in 0..150 {
                        let tags = Tags::from([("n".to_string(), format!("{writer}-{number}"))]);
                        let id = intern_timeseries_series(store, "cpu", "busy", &tags);
                        let id = id.expect("series");
                        assert_eq!(kept_series_tags(store, "cpu", id), Some(tags));
                    }
                });
            }
            for _ in 0..2 {
                scope.spawn(|| {
                    let mut known: HashMap<u64, Tags> = HashMap::new();
                    for round in 0..3_000_u64 {
                        let id = round * 7 % 300;
                        let found = kept_series_tags(&store, "cpu", id);
                        if let Some(tags) = known.get(&id) {
                            assert_eq!(found.as_ref(), Some(tags), "{id}");
                        } else if let Some(tags) = found {
                            known.insert(id, tags);
                        }
                    }
                });
            }
        });
    }
}
