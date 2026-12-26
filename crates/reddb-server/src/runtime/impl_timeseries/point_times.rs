//! Most dashboards ask for the newest part of a time series. The time of a
//! point is at hand, while its tags have to be copied from the list of series.
//! So the time is tested first, on the point as it is stored.
use crate::storage::query::planner::hypertable_pruning::point_time_bounds;
use crate::storage::unified::entity::{EntityData, UnifiedEntity};
use reddb_rql::ast::Filter;

/// The times that a condition leaves possible. The whole condition is still
/// tested on every point that is in here.
pub(crate) struct PointTimes(Option<(i128, i128)>);

impl PointTimes {
    /// `table_names` are the names under which the condition can name the table.
    pub(crate) fn of(filter: Option<&Filter>, table_names: &[&str]) -> Self {
        Self(filter.and_then(|filter| point_time_bounds(filter, table_names)))
    }

    pub(crate) fn bounded(&self) -> bool {
        self.0.is_some()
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
}

#[cfg(test)]
mod tests {
    use super::super::hydration_tests::POINTS_WITH_TAGS;
    use crate::RedDBRuntime;

    const START: i64 = 1_796_601_600_000_000_000;
    const SECOND: i64 = 1_000_000_000;

    fn runtime(points: i64) -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        exec(&runtime, "CREATE TIMESERIES seen");
        for first in (0..points).step_by(500) {
            let rows: Vec<_> = (first..points.min(first + 500))
                .map(|point| {
                    let time = START + point * SECOND;
                    let host = point % 7;
                    format!(r#"('people', {point}, {{"host":"h{host}"}}, {time})"#)
                })
                .collect();
            let rows = rows.join(", ");
            exec(
                &runtime,
                &format!("INSERT INTO seen (metric, value, tags, timestamp) VALUES {rows}"),
            );
        }
        runtime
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
                (1_900..2_000).filter(|point| point % 7 == 3).count(),
            ),
            (
                format!("SELECT s.value AS n FROM seen AS s WHERE s.timestamp >= {from}"),
                100,
            ),
            (
                format!(
                    "SELECT timestamp AS ts, value AS n, tags FROM seen WHERE metric = 'people' \
                     AND tags.host = 'h3' AND timestamp >= {from} ORDER BY timestamp DESC LIMIT 12000"
                ),
                (1_900..2_000).filter(|point| point % 7 == 3).count(),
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
}
