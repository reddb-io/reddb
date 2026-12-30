use super::RedDBRuntime;
use crate::storage::timeseries::hypertable::StoredChunks;
use crate::storage::{RedDB, StoreError, UnifiedEntity};

pub(crate) fn list_chunks_of_new_rows<'a>(
    db: &RedDB,
    collection: &str,
    rows: impl IntoIterator<Item = &'a UnifiedEntity>,
) {
    let registry = db.hypertables();
    let Some(spec) = registry.get(collection) else {
        return;
    };
    let schema = db
        .store()
        .get_collection(collection)
        .and_then(|manager| manager.column_schema());
    registry.list_rows(&spec, rows, schema.as_ref().map(|names| names.as_slice()));
}

impl RedDBRuntime {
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
                registry.set_chunks_complete(&spec.name);
            }
        }
    }

    pub(super) fn tables_with_unlisted_chunks(&self) -> Vec<String> {
        let mut specs = self.db().hypertables().list();
        specs.retain(|spec| !spec.chunks_complete);
        specs.into_iter().map(|spec| spec.name).collect()
    }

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
pub(super) fn run_hypertable_writer(
    test: &str,
    case: &str,
    write: impl FnOnce(&std::path::Path, &str) -> RedDBRuntime,
) -> tempfile::TempDir {
    const CHILD: &str = "REDDB_TEST_HYPERTABLE_REPLAY_EXIT";
    const CASE: &str = "REDDB_TEST_HYPERTABLE_CHECKPOINT";
    if let Some(target) = std::env::var_os(CHILD) {
        let _runtime = write(target.as_ref(), &std::env::var(CASE).unwrap());
        std::process::exit(73);
    }
    let dir = tempfile::tempdir().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--test-threads=1"])
        .env(CHILD, dir.path())
        .env(CASE, case)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(73),
        "{case}: {}{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    dir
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

    fn open(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::persistent(path.join("data.rdb")))
            .expect("runtime")
    }

    fn write_before_exit(path: &Path, _: &str) -> RedDBRuntime {
        let runtime = open(path);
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
        runtime
    }

    #[test]
    fn a_time_range_finds_rows_that_came_after_the_last_checkpoint() {
        let directory = run_hypertable_writer(
            "runtime::chunk_list::tests::a_time_range_finds_rows_that_came_after_the_last_checkpoint",
            "replayed", write_before_exit,
        );
        let crashed = directory.path();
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
        let runtime = open(crashed);
        check(&runtime);
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        check(&open(crashed));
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
            ..Default::default()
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
