//! Most dashboards ask for the newest part of a time series. Two things keep
//! the other points cheap. Blocks of saved points that end before the asked
//! time are not read at all. And the time of a point is tested before its tags
//! are copied from the list of series.
use super::hypertable_block_cache::get_or_build_fence_for_topk;
use crate::runtime::query_budget::charge;
use crate::storage::query::planner::hypertable_pruning::point_time_bounds;
use crate::storage::unified::entity::{EntityData, UnifiedEntity};
use crate::storage::unified::SegmentManager;
use crate::storage::StoreError;
use crate::{RedDBError, RedDBResult};
use reddb_engine::storage::manager::{TimeBlocks, POINT_TIME, TIME_BLOCK_ROWS};
use reddb_engine::transaction::read::SnapshotContext;
use reddb_rql::ast::{FieldRef, Filter, Projection, TableQuery};

/// The times that a condition leaves possible. The whole condition is still
/// tested on every point that is in here.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct PointTimes(Option<(i128, i128)>);

#[cfg(test)]
thread_local! {
    /// Points that a scan of blocks looked at.
    static READ_BY_BLOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// `ORDER BY timestamp LIMIT n`: the first `rows` in the order of the time.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Newest {
    pub rows: usize,
    ascending: bool,
}

impl Newest {
    pub(crate) fn of(
        query: &TableQuery,
        table_name: &str,
        table_alias: &str,
        projections: &[Projection],
    ) -> Option<Self> {
        let first = query.order_by.first()?;
        if first.expr.is_some()
            || query.distinct
            || !query.distinct_on.is_empty()
            || query.sessionize.is_some()
        {
            return None;
        }
        let FieldRef::TableColumn { table, column } = &first.field else {
            return None;
        };
        let of_point = matches!(column.as_str(), "timestamp" | "timestamp_ns" | "time")
            && (table.is_empty() || table == table_name || table == table_alias);
        // `SELECT value AS timestamp` orders by the value.
        let renamed = projections.iter().any(|projection| match projection {
            Projection::Alias(_, alias) | Projection::Field(_, Some(alias)) => alias == column,
            _ => false,
        });
        let rows = query.offset.unwrap_or(0).checked_add(query.limit?)?;
        (of_point && !renamed && rows > 0).then_some(Self {
            rows: usize::try_from(rows).ok()?,
            ascending: first.ascending,
        })
    }
}

impl PointTimes {
    /// `table_names` are the names under which the condition can name the table.
    pub(crate) fn of(filter: Option<&Filter>, table_names: &[&str]) -> Self {
        Self(filter.and_then(|filter| point_time_bounds(filter, table_names)))
    }

    /// True for a point that cannot satisfy the condition, whatever its tags
    /// are. Never for a row of another kind.
    #[inline]
    pub(crate) fn leave_out(&self, entity: &UnifiedEntity) -> bool {
        match (&self.0, &entity.data) {
            (Some((low, high)), EntityData::TimeSeries(point)) => {
                let time = i128::from(point.timestamp_ns);
                time < *low || time > *high
            }
            _ => false,
        }
    }

    pub(crate) fn all() -> Self {
        Self(None)
    }

    fn whole(&self) -> (i64, i64) {
        let (low, high) = self.0.unwrap_or((i128::MIN, i128::MAX));
        let limit = |time: i128| time.clamp(i64::MIN.into(), i64::MAX.into()) as i64;
        (limit(low), limit(high))
    }

    /// Find the times of the saved blocks if nobody did since the start. This
    /// reads all saved points once.
    pub(crate) fn learn_blocks(&self, manager: &SegmentManager) -> RedDBResult<()> {
        if self.0.is_some() {
            blocks_of(manager)?;
        }
        Ok(())
    }

    /// The parts of these times to read one after the other, until one has as
    /// many matching points as `newest` wants. Each contains the one before,
    /// and the last is the whole. Nearly always the first is enough.
    pub(crate) fn parts(
        &self,
        manager: &SegmentManager,
        newest: Option<Newest>,
    ) -> RedDBResult<Vec<Self>> {
        if self.0.is_none() && newest.is_none() {
            return Ok(vec![*self]);
        }
        let blocks = blocks_of(manager)?;
        Ok(match (blocks, newest) {
            (Some(blocks), Some(newest)) => self.parts_of(&blocks, newest),
            _ => vec![*self],
        })
    }

    fn parts_of(&self, blocks: &TimeBlocks, newest: Newest) -> Vec<Self> {
        let (low, high) = self.whole();
        // Without the limits of `whole`: a point in memory can be behind them.
        let (first, last) = self.0.unwrap_or((i128::MIN, i128::MAX));
        // The end of each block that is nearest to the first wanted row, and
        // the order in which the blocks can hold it.
        let mut ends: Vec<i64> = blocks
            .blocks
            .iter()
            .filter(|block| block.max_ts >= low && block.min_ts <= high)
            .map(|block| match newest.ascending {
                true => block.min_ts,
                false => block.max_ts,
            })
            .collect();
        match newest.ascending {
            true => ends.sort_unstable(),
            false => ends.sort_unstable_by(|a, b| b.cmp(a)),
        }
        let mut parts = Vec::new();
        let mut read = newest.rows.saturating_mul(2).div_ceil(TIME_BLOCK_ROWS) + 1;
        while read < ends.len() / 2 {
            // Every point of the other blocks is behind this time.
            let end = i128::from(ends[read]);
            let part = match newest.ascending {
                true => (first, end - 1),
                false => (end + 1, last),
            };
            if part.0 <= part.1 {
                parts.push(Self(Some(part)));
            }
            read = read.saturating_mul(4);
        }
        parts.push(*self);
        parts
    }

    /// Visit all points of these times and maybe others. Returns `false` when
    /// nothing was visited, because the blocks are no help.
    pub(crate) fn scan(
        &self,
        manager: &SegmentManager,
        snapshot: Option<&SnapshotContext>,
        visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<bool, StoreError> {
        // Such a transaction has to know everything that it could have read.
        if self.0.is_none() || snapshot.is_some_and(|ctx| ctx.serializable_reader.is_some()) {
            return Ok(false);
        }
        let (low, high) = self.whole();
        #[cfg(test)]
        let visit = {
            let mut visit = visit;
            move |entity: &UnifiedEntity| {
                READ_BY_BLOCKS.with(|read| read.set(read.get() + 1));
                visit(entity)
            }
        };
        let done = manager.try_with_pinned_backing(|view| {
            let Some(blocks) = view.time_blocks(POINT_TIME) else {
                return Ok(false);
            };
            let Some(spans) = blocks.spans(low, high) else {
                return Ok(false);
            };
            view.visit_time_spans(&blocks, &spans, (low, high), usize::MAX, visit)
        })?;
        Ok(done.unwrap_or(false))
    }

    /// Like [`Self::scan`], and reads everything when the blocks are no help.
    pub(crate) fn scan_or_read_all(
        &self,
        manager: &SegmentManager,
        snapshot: Option<&SnapshotContext>,
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let visible =
            |entity: &UnifiedEntity| SegmentManager::scan_entity_visible(snapshot, entity);
        if self.scan(manager, snapshot, |entity| {
            !visible(entity) || visit(entity)
        })? {
            return Ok(());
        }
        manager.try_scan_for_each(snapshot, usize::MAX, visit)
    }
}

/// The times of the saved blocks of a time series. Rows of another kind have
/// no such time, which shows at the first one.
fn blocks_of(manager: &SegmentManager) -> RedDBResult<Option<std::sync::Arc<TimeBlocks>>> {
    let mut stopped = None;
    let blocks = manager.try_with_pinned_backing(|view| {
        if view.total_entities() < 4 * TIME_BLOCK_ROWS as u64 {
            return Ok(None);
        }
        get_or_build_fence_for_topk(POINT_TIME, view, || match charge(0) {
            Ok(()) => true,
            Err(error) => {
                stopped = Some(error);
                false
            }
        })
    });
    match stopped {
        Some(error) => Err(error),
        None => Ok(blocks.map_err(RedDBError::from)?.flatten()),
    }
}

#[cfg(test)]
mod tests {
    use super::super::hydration_tests::POINTS_WITH_TAGS;
    use super::{POINT_TIME, READ_BY_BLOCKS};
    use crate::storage::schema::Value;
    use crate::RedDBRuntime;

    const START: i64 = 1_796_601_600_000_000_000;
    const SECOND: i64 = 1_000_000_000;

    fn runtime(points: i64) -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        exec(&runtime, "CREATE TIMESERIES seen");
        add(&runtime, 0..points);
        runtime
    }

    fn add(runtime: &RedDBRuntime, points: std::ops::Range<i64>) {
        for first in points.clone().step_by(500) {
            let rows: Vec<_> = (first..points.end.min(first + 500))
                .map(|point| {
                    let time = START + point * SECOND;
                    let host = point % 7;
                    format!(r#"('people', {point}, {{"host":"h{host}"}}, {time})"#)
                })
                .collect();
            let rows = rows.join(", ");
            exec(
                runtime,
                &format!("INSERT INTO seen (metric, value, tags, timestamp) VALUES {rows}"),
            );
        }
    }

    /// The column `n` of every row.
    fn exec(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
        let result = runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(200)]));
        let value = |record: &crate::storage::query::unified::UnifiedRecord| {
            record.get("n").map_or_else(String::new, |n| n.to_string())
        };
        result.result.records.iter().map(value).collect()
    }

    #[test]
    fn points_outside_the_range_are_left_out_before_their_tags_are_read() {
        let runtime = runtime(2_000);
        let from = START + 1_900 * SECOND;
        for (sql, rows) in [
            (
                format!("SELECT value AS n FROM seen WHERE timestamp >= {from}"),
                100,
            ),
            (
                format!(
                    "SELECT value AS n, tags FROM seen WHERE metric = 'people' \
                     AND timestamp >= {from} ORDER BY timestamp DESC LIMIT 50"
                ),
                50,
            ),
            (
                format!(
                    "SELECT value AS n FROM seen WHERE tags.host = 'h3' AND timestamp >= {from}"
                ),
                14,
            ),
            (
                format!("SELECT s.value AS n FROM seen AS s WHERE s.timestamp >= {from}"),
                100,
            ),
            (
                format!(
                    "SELECT COUNT(*) AS n FROM seen WHERE tags.host = 'h3' AND timestamp >= {from}"
                ),
                1,
            ),
            (
                format!(
                    "SELECT metric, AVG(value) AS n FROM seen WHERE timestamp >= {from} \
                     GROUP BY metric"
                ),
                1,
            ),
        ] {
            let before = POINTS_WITH_TAGS.with(std::cell::Cell::get);
            let found = exec(&runtime, &sql);
            let read = POINTS_WITH_TAGS.with(std::cell::Cell::get) - before;
            assert_eq!(found.len(), rows, "{sql}: {found:?}");
            assert!(read <= 200, "{sql}: {read} points got their tags");
        }
    }

    /// Each condition also with a sum in it, which gives no range.
    #[test]
    fn a_range_finds_what_a_full_read_finds() {
        let runtime = runtime(300);
        let (a, b) = (START + 100 * SECOND, START + 200 * SECOND);
        for range in [
            format!("timestamp >= {a}"),
            format!("timestamp > {a}"),
            format!("timestamp < {a}"),
            format!("timestamp <= {a}"),
            format!("timestamp = {a}"),
            format!("timestamp <> {a}"),
            format!("timestamp >= {a} AND timestamp <= {b}"),
            format!("timestamp = {a} OR timestamp = {b}"),
            format!("timestamp < {a} OR tags.host = 'h1'"),
            format!("timestamp < {a} OR timestamp > {b}"),
            format!("NOT (timestamp >= {a})"),
            format!("timestamp >= {a} AND value < 150 AND tags.host <> 'h2'"),
            format!("timestamp > {b} AND timestamp < {a}"),
        ] {
            let full = range.replace("timestamp", "timestamp + 0");
            for what in ["value AS n", "COUNT(*) AS n"] {
                let rows = |condition: &str| {
                    let sql = format!("SELECT {what} FROM seen WHERE {condition}");
                    let mut rows = exec(&runtime, &sql);
                    rows.sort();
                    rows
                };
                assert_eq!(rows(&range), rows(&full), "{what}: {range}");
            }
        }
        let count = |condition: String| {
            let sql = format!("SELECT COUNT(*) AS n FROM seen WHERE {condition}");
            exec(&runtime, &sql)
        };
        assert_eq!(count(format!("timestamp BETWEEN {a} AND {b}")), ["101"]);
        assert_eq!(count(format!("timestamp IN ({a}, {b}, 5)")), ["2"]);
    }

    fn on_disk(directory: &tempfile::TempDir) -> RedDBRuntime {
        let options = crate::RedDBOptions::persistent(directory.path().join("blocks.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("open")
    }

    /// Random numbers that are the same in every run.
    struct Random(u64);

    impl Random {
        fn below(&mut self, below: i64) -> i64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % below as u64) as i64
        }

        fn chance(&mut self, percent: i64) -> bool {
            self.below(100) < percent
        }
    }

    /// A time series, or a hypertable, whose rows can also be changed.
    struct Points {
        runtime: RedDBRuntime,
        hypertable: bool,
        random: Random,
        next: i64,
        clock: i64,
    }

    impl Points {
        fn time(&self) -> &'static str {
            if self.hypertable {
                "ts"
            } else {
                "timestamp"
            }
        }

        fn host(&self, host: &str) -> String {
            match self.hypertable {
                true => format!("host = '{host}'"),
                false => format!("tags.host = '{host}'"),
            }
        }

        /// Three points in a row have the same time, and some come late.
        fn insert(&mut self, points: i64) {
            let mut rows = Vec::new();
            for _ in 0..points {
                let n = self.next;
                self.next += 1;
                self.clock += i64::from(n % 3 == 0);
                let time = match self.random.chance(4) {
                    true => self.random.below(self.clock + 1),
                    false => self.clock,
                };
                let time = START + time * SECOND;
                // The newest points have no `rare` one.
                let host = match n % 40 {
                    7 if n < 2_000 => "rare".to_string(),
                    host => format!("h{}", host % 5),
                };
                rows.push(match self.hypertable {
                    true => format!("({time}, {n}, '{host}')"),
                    false => format!(r#"('people', {n}, {{"host":"{host}"}}, {time})"#),
                });
            }
            let columns = match self.hypertable {
                true => "ts, value, host",
                false => "metric, value, tags, timestamp",
            };
            for rows in rows.chunks(500) {
                let rows = rows.join(", ");
                exec(
                    &self.runtime,
                    &format!("INSERT INTO seen ({columns}) VALUES {rows}"),
                );
            }
        }

        /// Time and `n` of each row, in the order of the answer.
        fn rows(&self, sql: &str) -> Vec<(i64, i64)> {
            let result = self
                .runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            let whole = |value: Option<&Value>| match value {
                Some(Value::Float(n)) => *n as i64,
                Some(Value::UnsignedInteger(n)) => *n as i64,
                Some(Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n)) => *n,
                other => panic!("{sql}: {other:?}"),
            };
            let records = &result.result.records;
            records
                .iter()
                .map(|record| (whole(record.get("t")), whole(record.get("n"))))
                .collect()
        }

        /// Some questions against the answer of a read of everything.
        fn check(&mut self, state: &str) {
            let time = self.time();
            for _ in 0..3 {
                let a = START + self.random.below(self.clock + 1) * SECOND;
                let b = a + self.random.below(self.clock / 4 + 2) * SECOND;
                let last = START + (self.clock - self.random.below(60)) * SECOND;
                let range = match self.random.below(6) {
                    0 => format!("{time} >= {a}"),
                    1 => format!("{time} < {a}"),
                    2 => format!("{time} >= {a} AND {time} <= {b}"),
                    3 => format!("{time} = {a}"),
                    _ => format!("{time} >= {last}"),
                };
                let host = match self.random.below(4) {
                    0 => format!(" AND {}", self.host("rare")),
                    1 => format!(" AND {}", self.host("h3")),
                    _ => String::new(),
                };
                let what = format!("SELECT {time} AS t, value AS n FROM seen");
                // A sum gives no range, so everything is read.
                let full = range.replace(time, &format!("{time} + 0"));
                let mut all = self.rows(&format!("{what} WHERE {full}{host}"));
                all.sort_unstable();
                let mut found = self.rows(&format!("{what} WHERE {range}{host}"));
                found.sort_unstable();
                assert_eq!(found, all, "{state}: {range}{host}");

                let count = format!("SELECT COUNT(*) AS n FROM seen WHERE {range}{host}");
                assert_eq!(
                    exec(&self.runtime, &count),
                    [all.len().to_string()],
                    "{state}: {count}"
                );

                let condition = match self.random.chance(50) {
                    true => format!(" WHERE {range}{host}"),
                    false => {
                        let host = match host.strip_prefix(" AND ") {
                            Some(host) => format!(" WHERE {host}"),
                            None => String::new(),
                        };
                        all = self.rows(&format!("{what}{host}"));
                        host
                    }
                };
                let limit = 1 + self.random.below(90) as usize;
                let offset = self.random.below(3) as usize * self.random.below(300) as usize;
                for descending in [true, false] {
                    let order = if descending { "DESC" } else { "ASC" };
                    let sql = format!(
                        "{what}{condition} ORDER BY {time} {order} LIMIT {limit} OFFSET {offset}"
                    );
                    let found = self.rows(&sql);
                    all.sort_unstable();
                    let mut times: Vec<_> = all.iter().map(|(time, _)| *time).collect();
                    if descending {
                        times.reverse();
                    }
                    let times: Vec<_> = times.into_iter().skip(offset).take(limit).collect();
                    let found_times: Vec<_> = found.iter().map(|(time, _)| *time).collect();
                    assert_eq!(found_times, times, "{state}: {sql}");
                    let mut different = found.clone();
                    different.sort_unstable();
                    different.dedup();
                    assert_eq!(different.len(), found.len(), "{state}: {sql}: a row twice");
                    for row in found {
                        assert!(all.binary_search(&row).is_ok(), "{state}: {sql}: {row:?}");
                    }
                }
            }
        }
    }

    /// Late points, equal times, changed times and deleted rows, before and
    /// after saves and restarts. Every answer is compared with a full read.
    fn random_changes(hypertable: bool, seed: u64) {
        let directory = tempfile::tempdir().expect("directory");
        let mut points = Points {
            runtime: on_disk(&directory),
            hypertable,
            random: Random(seed),
            next: 0,
            clock: 0,
        };
        let no_cache = "SET CONFIG runtime.result_cache.enabled = false";
        exec(&points.runtime, no_cache);
        exec(
            &points.runtime,
            match hypertable {
                true => "CREATE HYPERTABLE seen TIME_COLUMN ts CHUNK_INTERVAL '10m'",
                false => "CREATE TIMESERIES seen",
            },
        );
        points.insert(2_500);
        for step in 0..16 {
            let change = match step {
                // Rows are deleted, then a save and a restart, then a question.
                5 => 6,
                6 => 4,
                0 | 7 => 5,
                _ => points.random.below(7),
            };
            let a = points.random.below(points.next);
            let some = 1 + points.random.below(400);
            let to = START + points.random.below(points.clock + 200) * SECOND;
            match change {
                0..=2 => points.insert(some),
                3 if hypertable => {
                    let sql = format!(
                        "UPDATE seen SET ts = {to} WHERE value >= {a} AND value < {}",
                        a + some / 8
                    );
                    exec(&points.runtime, &sql);
                }
                4 => {
                    points.runtime.checkpoint().expect("checkpoint");
                    points.check(&format!("seed {seed}, step {step}, saved"));
                    drop(points.runtime);
                    points.runtime = on_disk(&directory);
                    exec(&points.runtime, no_cache);
                }
                5 => points.runtime.checkpoint().expect("checkpoint"),
                6 if hypertable => {
                    let sql = format!(
                        "DELETE FROM seen WHERE value >= {a} AND value < {}",
                        a + 3 * some
                    );
                    exec(&points.runtime, &sql);
                }
                _ => points.insert(some / 4 + 1),
            }
            points.check(&format!("seed {seed}, step {step}, change {change}"));
        }
        if !hypertable {
            let read = READ_BY_BLOCKS.with(std::cell::Cell::get);
            assert!(read > 0, "no answer came from the blocks");
        }
    }

    #[test]
    fn points_are_found_after_random_changes() {
        for seed in 1..=3 {
            random_changes(false, seed);
        }
    }

    #[test]
    fn rows_of_a_hypertable_are_found_after_random_changes() {
        for seed in 11..=13 {
            random_changes(true, seed);
        }
    }

    /// 20,000 points, 79 blocks.
    #[test]
    fn a_range_or_the_newest_points_read_only_their_blocks() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = on_disk(&directory);
        exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        exec(&runtime, "CREATE TIMESERIES seen");
        add(&runtime, 0..20_000);
        runtime.checkpoint().expect("checkpoint");
        let from = START + 19_900 * SECOND;
        let old = START + 5_000 * SECOND;
        let questions = |more: usize| {
            [
                (
                    format!("SELECT value AS n FROM seen WHERE timestamp >= {from}"),
                    100 + more,
                ),
                (
                    format!(
                        "SELECT value AS n, tags FROM seen WHERE metric = 'people' \
                         AND timestamp >= {old} ORDER BY timestamp DESC LIMIT 50"
                    ),
                    50,
                ),
                (
                    "SELECT value AS n FROM seen ORDER BY timestamp DESC LIMIT 50".into(),
                    50,
                ),
                (
                    "SELECT value AS n FROM seen ORDER BY timestamp LIMIT 50 OFFSET 100".into(),
                    50,
                ),
                (
                    format!(
                        "SELECT COUNT(*) AS n FROM seen WHERE tags.host = 'h3' \
                         AND timestamp >= {from}"
                    ),
                    1,
                ),
                (
                    format!("SELECT AVG(value) AS n FROM seen WHERE timestamp >= {from}"),
                    1,
                ),
            ]
        };
        let ask = |more: usize, state: &str| {
            for (sql, rows) in questions(more) {
                let before = READ_BY_BLOCKS.with(std::cell::Cell::get);
                let found = exec(&runtime, &sql);
                let read = READ_BY_BLOCKS.with(std::cell::Cell::get) - before;
                assert_eq!(found.len(), rows, "{state}: {sql}");
                assert!(
                    (1..=2_000).contains(&read),
                    "{state}: {sql}: {read} points read"
                );
            }
        };
        ask(0, "saved");
        add(&runtime, 20_000..20_300);
        ask(300, "more in memory");
        runtime.checkpoint().expect("checkpoint");
        ask(300, "saved again");
        // The blocks were widened by that save and not learned again.
        let store = runtime.db().store();
        let manager = store.get_collection("seen").expect("seen");
        let blocks = manager.try_with_pinned_backing(|view| Ok(view.time_blocks(POINT_TIME)));
        let blocks = blocks.expect("read").flatten().expect("blocks");
        assert_eq!(blocks.total_rows, 20_300);
        assert_eq!(blocks.blocks.len(), 79 + 2);
    }
}
