//! Keep the chunk list of hypertables and time series complete. A query answers
//! a time range that no listed chunk covers without reading a row, so a chunk
//! that is missing there hides its rows.

use std::sync::Arc;

use super::RedDBRuntime;
use crate::storage::timeseries::hypertable::{HypertableRegistry, StoredChunks};
use crate::storage::{RedDB, StoreError, UnifiedEntity};

/// The chunks of rows that are being stored. Until they are, the expiry can
/// find a chunk empty and take it off the list, so this lists it again.
pub(crate) struct ListedChunks {
    registry: Arc<HypertableRegistry>,
    collection: String,
    chunks: StoredChunks,
    watches: u64,
}

impl Drop for ListedChunks {
    fn drop(&mut self) {
        if self.registry.watches() != self.watches {
            self.registry
                .add_stored_chunks(&self.collection, &self.chunks);
        }
    }
}

/// Call this before `rows` are stored in `collection`, and keep the result
/// until they are.
#[must_use]
pub(crate) fn list_chunks_of_new_rows<'a>(
    db: &RedDB,
    collection: &str,
    rows: impl IntoIterator<Item = &'a UnifiedEntity>,
) -> Option<ListedChunks> {
    let registry = db.hypertables();
    let spec = registry.get(collection)?;
    let watches = registry.watches();
    let schema = db
        .store()
        .get_collection(collection)
        .and_then(|manager| manager.column_schema());
    let schema = schema.as_ref().map(|names| names.as_slice());
    let chunks = registry.list_rows(&spec, rows, schema);
    Some(ListedChunks {
        registry: registry.clone(),
        collection: collection.to_string(),
        chunks,
        watches,
    })
}

impl RedDBRuntime {
    /// The list is saved with each checkpoint. After a crash, the rows that
    /// were stored since then come from the log and stand in memory.
    pub(super) fn list_chunks_of_recovered_rows(&self) {
        let db = self.db();
        let registry = db.hypertables();
        for spec in registry.list() {
            let Some(manager) = db.store().get_collection(&spec.name) else {
                continue;
            };
            let schema = manager.column_schema();
            let schema = schema.as_ref().map(|names| names.as_slice());
            let mut found = StoredChunks::default();
            manager.for_each_entity(|entity| {
                found.add(&spec, entity, schema);
                true
            });
            registry.add_stored_chunks(&spec.name, &found);
            if !manager.has_backing() {
                // Those were all its rows.
                registry.set_chunks_complete(&spec.name);
            }
        }
    }

    /// The tables whose list can miss chunks, because an older version wrote it.
    pub(super) fn tables_with_unlisted_chunks(&self) -> Vec<String> {
        let mut specs = self.db().hypertables().list();
        specs.retain(|spec| !spec.chunks_complete);
        specs.into_iter().map(|spec| spec.name).collect()
    }

    /// Read `table` once and list all its chunks. Until this is done, queries
    /// read the rows. It gives up when `stopped` says so.
    pub(super) fn list_all_chunks(
        &self,
        table: &str,
        stopped: impl Fn() -> bool,
    ) -> Result<(), StoreError> {
        let db = self.db();
        let registry = db.hypertables();
        let (Some(spec), Some(manager)) = (registry.get(table), db.store().get_collection(table))
        else {
            return Ok(());
        };
        let schema = manager.column_schema();
        let schema = schema.as_ref().map(|names| names.as_slice());
        let mut found = StoredChunks::default();
        let mut finished = true;
        // Every stored version of a row: one that is hidden now can be visible
        // to an older reader.
        manager.try_for_each_entity(usize::MAX, |entity| {
            found.add(&spec, entity, schema);
            finished = !stopped();
            finished
        })?;
        if finished {
            registry.add_stored_chunks(table, &found);
            registry.set_chunks_complete(table);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::{CreateRowInput, CreateRowsBatchInput};
    use crate::RedDBOptions;
    use std::path::Path;

    const HOUR: u64 = 3_600_000_000_000;
    const DAY: u64 = 24 * HOUR;
    const START: u64 = 20_000 * DAY;

    fn run(runtime: &RedDBRuntime, sql: &str) {
        runtime.execute_query(sql).expect(sql);
    }

    fn found(runtime: &RedDBRuntime, sql: &str) -> usize {
        let answer = runtime.execute_query(sql).expect(sql);
        answer.result.records.len()
    }

    fn chunks(runtime: &RedDBRuntime, table: &str) -> Vec<(u64, u64)> {
        let chunks = runtime.db().hypertables().show_chunks(table);
        chunks
            .iter()
            .map(|chunk| ((chunk.id.start_ns - START) / HOUR, chunk.row_count))
            .collect()
    }

    fn complete(runtime: &RedDBRuntime, table: &str) -> bool {
        let spec = runtime.db().hypertables().get(table).expect(table);
        spec.chunks_complete
    }

    fn hours() -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        run(
            &runtime,
            "CREATE HYPERTABLE t TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        );
        run(&runtime, "ALTER TABLE t SET APPEND_ONLY = false");
        run(
            &runtime,
            &format!("INSERT INTO t (ts, v) VALUES ({START}, 1)"),
        );
        runtime
    }

    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir(to).expect("directory");
        for entry in std::fs::read_dir(from).expect("files") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).expect("copy");
            }
        }
    }

    #[test]
    fn a_time_range_finds_rows_that_came_after_the_last_checkpoint() {
        let directory = tempfile::tempdir().expect("directory");
        let live = directory.path().join("live");
        std::fs::create_dir(&live).expect("directory");
        let open = |path: &Path| {
            RedDBRuntime::with_options(RedDBOptions::persistent(path.join("data.rdb")))
                .expect("runtime")
        };
        let runtime = open(&live);
        run(
            &runtime,
            "CREATE HYPERTABLE t TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        );
        run(&runtime, "CREATE TIMESERIES s");
        let add = |day: u64| {
            let time = START + day * DAY;
            run(
                &runtime,
                &format!(
                    "INSERT INTO t (ts, v) VALUES ({time}, 1), ({}, 2)",
                    time + 1
                ),
            );
            run(
                &runtime,
                &format!("INSERT INTO s (metric, value, timestamp) VALUES ('m', 1, {time})"),
            );
        };
        add(0);
        runtime.checkpoint().expect("checkpoint");
        add(3);

        // The files as a crash leaves them now.
        let crashed = directory.path().join("crashed");
        copy(&live, &crashed);
        drop(runtime);
        let check = |runtime: &RedDBRuntime| {
            for day in [0, 3] {
                let (from, to) = (START + day * DAY, START + (day + 1) * DAY);
                let sql = format!("SELECT v FROM t WHERE ts >= {from} AND ts < {to}");
                assert_eq!(found(runtime, &sql), 2, "{sql}");
                let sql =
                    format!("SELECT value FROM s WHERE timestamp >= {from} AND timestamp < {to}");
                assert_eq!(found(runtime, &sql), 1, "{sql}");
            }
            let sql = format!("SELECT v FROM t WHERE ts >= {}", START + 4 * DAY);
            assert_eq!(found(runtime, &sql), 0);
            for table in ["t", "s"] {
                let hours: Vec<u64> = chunks(runtime, table).iter().map(|chunk| chunk.0).collect();
                assert_eq!(hours, [0, 72], "{table}");
                assert!(complete(runtime, table), "{table}");
            }
        };
        let runtime = open(&crashed);
        check(&runtime);
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        check(&open(&crashed));
    }

    #[test]
    fn an_update_of_the_time_keeps_the_row_in_reach() {
        let runtime = hours();
        let time = START + 9 * HOUR;
        run(&runtime, &format!("UPDATE t SET ts = {time} WHERE v = 1"));
        let sql = format!("SELECT v FROM t WHERE ts >= {time}");
        assert_eq!(found(&runtime, &sql), 1);
        assert!(complete(&runtime, "t"));
    }

    #[test]
    fn a_time_range_finds_rows_that_were_not_inserted_with_sql() {
        let runtime = hours();
        let row = |hour: u64| CreateRowInput {
            collection: "t".into(),
            fields: vec![(
                "ts".into(),
                reddb_types::Value::Integer((START + hour * HOUR) as i64),
            )],
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        };
        crate::application::EntityUseCases::new(&runtime)
            .create_row(row(5))
            .expect("row");
        runtime
            .create_rows_batch_count(CreateRowsBatchInput {
                collection: "t".into(),
                rows: vec![row(7), row(9)],
                suppress_events: false,
            })
            .expect("rows");
        for hour in [5, 7, 9] {
            let sql = format!("SELECT ts FROM t WHERE ts = {}", START + hour * HOUR);
            assert_eq!(found(&runtime, &sql), 1, "{sql}");
        }
    }

    #[test]
    fn a_time_without_a_chunk_is_never_skipped() {
        for time in ["-5", "5000000000000000.5"] {
            let runtime = hours();
            run(
                &runtime,
                &format!("INSERT INTO t (ts, v) VALUES ({time}, 2)"),
            );
            assert!(!complete(&runtime, "t"));
            let sql = "SELECT v FROM t WHERE ts < 6000000000000000";
            assert_eq!(found(&runtime, sql), 1, "{time}");

            // The list can't become complete while that row exists.
            runtime.list_all_chunks("t", || false).expect("list");
            assert!(!complete(&runtime, "t"));
        }
    }

    #[test]
    fn the_list_of_an_older_version_is_completed_once() {
        let runtime = hours();
        let late = START + 5 * HOUR;
        run(
            &runtime,
            &format!(
                "INSERT INTO t (ts, v) VALUES ({late}, 2), ({}, 3)",
                late + 1
            ),
        );
        // As such a version left it after a crash.
        let db = runtime.db();
        let mut spec = db.hypertables().get("t").expect("spec");
        spec.chunks_complete = false;
        db.hypertables().drop_hypertable("t");
        db.hypertables().register(spec);
        db.hypertables().route("t", START);

        let sql = format!("SELECT v FROM t WHERE ts >= {late}");
        assert_eq!(found(&runtime, &sql), 2);
        assert_eq!(runtime.tables_with_unlisted_chunks(), ["t"]);

        runtime.list_all_chunks("t", || true).expect("stopped");
        assert!(!complete(&runtime, "t"), "a shutdown came first");
        runtime.list_all_chunks("t", || false).expect("list");
        assert!(complete(&runtime, "t"));
        assert_eq!(chunks(&runtime, "t"), [(0, 1), (5, 2)]);
        assert_eq!(found(&runtime, &sql), 2);
        assert!(runtime.tables_with_unlisted_chunks().is_empty());
    }
}
