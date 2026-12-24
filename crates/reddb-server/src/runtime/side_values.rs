//! Values of a row that are stored beside it, for the conditions of a `DELETE`.
//!
//! A point of a time series stores only the number of its series; the tags are
//! kept once per series, in a collection of their own. The metadata of a
//! vector is kept beside the vector. A condition that is tested on the stored
//! row alone takes these values for missing, and then `NOT IN`, `NOT (...)`
//! and `IS NULL` accept every row.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::sync::OnceLock;

use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::catalog::CollectionModel;
use crate::storage::{EntityData, UnifiedEntity};
use reddb_rql::ast::Filter;

/// What one `DELETE` reads beside its rows. Nothing is looked up before the
/// first row that needs it.
#[derive(Default)]
pub(super) struct SideValues {
    /// The columns that the condition names.
    columns: OnceLock<BTreeSet<String>>,
    tags: OnceLock<HashMap<u64, HashMap<String, String>>>,
}

impl SideValues {
    /// Whether `filter` reads a tag of the time series `table`.
    pub(super) fn tags_read_by(runtime: &RedDBRuntime, table: &str, filter: &Filter) -> bool {
        names(&filter_columns(table, filter), "tags")
            && runtime
                .db()
                .collection_contract_arc(table)
                .is_some_and(|contract| {
                    matches!(contract.declared_model, CollectionModel::TimeSeries(_))
                })
    }

    /// The row as the condition has to see it. `outer` are the columns that a
    /// subquery reads of it.
    pub(super) fn complete<'a>(
        &self,
        runtime: &RedDBRuntime,
        table: &str,
        filter: &Filter,
        outer: Option<&BTreeSet<String>>,
        entity: &'a UnifiedEntity,
    ) -> RedDBResult<Cow<'a, UnifiedEntity>> {
        let named = |column: &str| {
            let columns = self.columns.get_or_init(|| filter_columns(table, filter));
            names(columns, column) || outer.is_some_and(|outer| names(outer, column))
        };
        let series = match &entity.data {
            EntityData::TimeSeries(point) if point.tags.is_empty() => point.series_id,
            // The metadata is not part of the row that is tested here.
            EntityData::Vector(_) if named("metadata") => {
                return Err(RedDBError::Query(
                    "DELETE can't test the `metadata` of a vector. \
                     Name the vectors by `rid` or `content`. If a row policy \
                     reads the metadata, delete each vector over HTTP: \
                     `DELETE /collections/<name>/entities/<rid>`"
                        .into(),
                ));
            }
            _ => None,
        };
        let Some(series) = series.filter(|_| named("tags")) else {
            return Ok(Cow::Borrowed(entity));
        };
        let tags = match self.tags.get() {
            Some(tags) => tags,
            None => {
                let store = runtime.db().store();
                let tags = super::impl_timeseries::load_timeseries_series_tags_map(&store, table)?;
                self.tags.get_or_init(|| tags)
            }
        };
        // Without its tags the point could be deleted by mistake.
        let tags = tags.get(&series).ok_or_else(|| {
            RedDBError::Internal(format!(
                "the tags of series {series} in '{table}' are missing"
            ))
        })?;
        let mut complete = entity.clone();
        if let EntityData::TimeSeries(point) = &mut complete.data {
            point.tags = tags.clone();
        }
        Ok(Cow::Owned(complete))
    }
}

fn filter_columns(table: &str, filter: &Filter) -> BTreeSet<String> {
    let mut columns = BTreeSet::new();
    super::authz::policy_columns::collect_filter_columns(filter, table, None, &mut columns);
    columns
}

/// Whether one of `columns` is `name` or a field inside it.
fn names(columns: &BTreeSet<String>, name: &str) -> bool {
    columns
        .iter()
        .filter_map(|column| column.split('.').next())
        // A rule can hold a keyword such as `metadata` in capitals.
        .any(|first| first.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(rt: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    fn metrics(rt: &RedDBRuntime, sql: &str) -> Vec<String> {
        let mut names: Vec<_> = run(rt, sql)
            .result
            .records
            .iter()
            .filter_map(|record| Some(record.get("metric")?.as_text()?.to_string()))
            .collect();
        names.sort();
        names
    }

    fn series(rt: &RedDBRuntime, name: &str) {
        for sql in [
            format!("CREATE TIMESERIES {name} RETENTION 700 d"),
            format!("ALTER TABLE {name} SET APPEND_ONLY = false"),
            format!(
                "INSERT INTO {name} (metric, value, tags) VALUES ('m0', 0, {{\"org\": \"a\"}})"
            ),
            format!(
                "INSERT INTO {name} (metric, value, tags) VALUES ('m1', 1, {{\"org\": \"b\"}})"
            ),
            format!(
                "INSERT INTO {name} (metric, value, tags) VALUES ('m2', 2, {{\"other\": \"1\"}})"
            ),
        ] {
            run(rt, &sql);
        }
    }

    #[test]
    fn a_name_in_capitals_reads_the_side_values() {
        let columns = |name: &str| BTreeSet::from([name.to_string()]);
        for name in ["metadata", "metadata.org", "METADATA", "METADATA.org"] {
            assert!(names(&columns(name), "metadata"), "{name}");
        }
        for name in ["metadata_org", "org.metadata", "meta"] {
            assert!(!names(&columns(name), "metadata"), "{name}");
        }
    }

    /// Every condition removes the points that the same `SELECT` shows.
    #[test]
    fn delete_reads_the_tags_like_select() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        let conditions = [
            ("tags.org = 'a'", Some("m0")),
            ("tags.org <> 'b'", None),
            ("tags.org IN ('b', 'c')", Some("m1")),
            ("tags.org NOT IN ('b')", None),
            ("NOT (tags.org = 'b')", None),
            ("tags.org IS NULL", Some("m2")),
            ("tags.org IS NOT NULL AND value > 0", Some("m1")),
            ("tags.org LIKE 'b%'", Some("m1")),
            ("COALESCE(tags.org, 'b') <> 'b'", Some("m0")),
            ("tags IS NULL", None),
        ];
        for (number, (condition, only)) in conditions.into_iter().enumerate() {
            let table = format!("tags_{number}");
            series(&rt, &table);
            let shown = metrics(&rt, &format!("SELECT * FROM {table} WHERE {condition}"));
            if let Some(only) = only {
                assert_eq!(shown, [only], "SELECT with {condition}");
            }
            run(&rt, &format!("DELETE FROM {table} WHERE {condition}"));
            let left = metrics(&rt, &format!("SELECT * FROM {table}"));
            let expected: Vec<_> = ["m0", "m1", "m2"]
                .into_iter()
                .filter(|name| !shown.iter().any(|shown| shown == name))
                .collect();
            assert_eq!(left, expected, "DELETE with {condition}");
        }
    }

    #[test]
    fn delete_by_tag_ignores_a_field_of_the_same_name() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        run(&rt, "CREATE TIMESERIES both RETENTION 700 d");
        run(&rt, "ALTER TABLE both SET APPEND_ONLY = false");
        for (metric, field, tag) in [("m0", "x", "y"), ("m1", "y", "x")] {
            run(
                &rt,
                &format!(
                    "INSERT INTO both (metric, value, org, tags) \
                     VALUES ('{metric}', 1, '{field}', {{\"org\": \"{tag}\"}})"
                ),
            );
        }
        run(&rt, "CREATE INDEX both_org ON both (org) USING HASH");
        run(&rt, "DELETE FROM both WHERE tags.org = 'x'");
        assert_eq!(metrics(&rt, "SELECT * FROM both"), ["m0"]);
    }

    #[test]
    fn delete_with_a_subquery_reads_the_tags() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        series(&rt, "outer_tags");
        run(&rt, "CREATE TABLE keep (org TEXT)");
        run(&rt, "INSERT INTO keep (org) VALUES ('b')");
        run(
            &rt,
            "DELETE FROM outer_tags WHERE tags.org IS NOT NULL \
             AND tags.org NOT IN (SELECT org FROM keep)",
        );
        assert_eq!(metrics(&rt, "SELECT * FROM outer_tags"), ["m1", "m2"]);
    }

    #[test]
    fn delete_stops_when_the_tags_are_missing() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        series(&rt, "lost");
        let store = rt.db().store();
        let catalog = store
            .get_collection("red.timeseries.series")
            .expect("series");
        let ids: Vec<_> = catalog
            .query_all(|_| true)
            .into_iter()
            .map(|entity| entity.id)
            .collect();
        for id in ids {
            store.delete("red.timeseries.series", id).expect("delete");
        }
        let error = rt
            .execute_query("DELETE FROM lost WHERE tags.org NOT IN ('b')")
            .expect_err("no tag can be read");
        assert!(error.to_string().contains("tags of series"), "{error}");
        assert_eq!(metrics(&rt, "SELECT * FROM lost").len(), 3);
        run(&rt, "DELETE FROM lost WHERE metric = 'm0'");
        assert_eq!(metrics(&rt, "SELECT * FROM lost"), ["m1", "m2"]);
    }

    #[test]
    fn delete_by_vector_metadata_is_refused() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        run(&rt, "CREATE VECTOR vecs DIM 2 METRIC cosine");
        for (content, metadata) in [
            ("m0", "{org:'a'}"),
            ("m1", "{org:'b'}"),
            ("m2", "{other:1}"),
        ] {
            run(
                &rt,
                &format!(
                    "INSERT INTO vecs VECTOR (dense, content, metadata) \
                     VALUES ([0.1, 0.2], '{content}', {metadata})"
                ),
            );
        }
        run(&rt, "CREATE TABLE orgs (org TEXT)");
        run(&rt, "INSERT INTO orgs (org) VALUES ('b')");
        for condition in [
            "metadata.org = 'a'",
            "metadata.org NOT IN ('b')",
            "NOT (metadata.org = 'b')",
            "vecs.metadata.org NOT IN ('b')",
            "metadata IS NULL",
            "COALESCE(metadata.org, 'a') = 'a'",
            "content = 'none' AND metadata.org IS NULL",
            "metadata.org NOT IN (SELECT org FROM orgs)",
            "NOT EXISTS (SELECT 1 FROM orgs WHERE orgs.org = vecs.metadata.org)",
        ] {
            let error = rt
                .execute_query(&format!("DELETE FROM vecs WHERE {condition}"))
                .expect_err(condition);
            assert!(
                error.to_string().contains("metadata"),
                "{condition}: {error}"
            );
        }
        assert_eq!(run(&rt, "SELECT * FROM vecs").result.records.len(), 3);
        run(&rt, "DELETE FROM vecs WHERE content = 'm0'");
        assert_eq!(run(&rt, "SELECT * FROM vecs").result.records.len(), 2);
        run(&rt, "DELETE FROM vecs");
        assert_eq!(run(&rt, "SELECT * FROM vecs").result.records.len(), 0);
    }
}
