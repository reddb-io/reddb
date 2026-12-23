//! The rows that `red dump` exports.

use reddb_engine::storage::manager::metadata_expiry_deadline_ms;
use reddb_engine::transaction::read::entity_visibility_check;

use super::RedDBRuntime;
use crate::storage::UnifiedEntity;
use crate::{RedDBError, RedDBResult};

impl RedDBRuntime {
    /// Visit the current version of every row in `collection`, in ID order,
    /// until `visit` returns `false`.
    ///
    /// Rows that a checkpoint moved to disk are read one at a time, so the
    /// collection doesn't have to fit in memory. A row that can't be read is
    /// an error, not a gap. This reads without permission checks, policies or
    /// masks: it is for the owner of the database file. `visit` runs under
    /// storage locks and must not use the database.
    pub fn for_each_dump_row(
        &self,
        collection: &str,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.to_string()))?;
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let now_ms = crate::utils::now_unix_millis();
        let _publication = store.vault_publication_lock.lock();
        manager.try_for_each_physical_with_metadata(|entity, metadata| {
            // A dump doesn't hold expiry times, so an expired row that is
            // still stored would come back for good.
            let expired = metadata
                .and_then(|metadata| metadata_expiry_deadline_ms(entity, &metadata))
                .is_some_and(|deadline_ms| deadline_ms <= now_ms);
            if expired || !entity_visibility_check(&snapshot, entity) {
                return true;
            }
            let mut entity = entity.clone();
            manager.restore_owned_row_schemas(std::iter::once(&mut entity));
            visit(&entity)
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    fn rows(runtime: &RedDBRuntime) -> Vec<(i64, String)> {
        let mut rows = Vec::new();
        runtime
            .for_each_dump_row("notes", |entity| {
                let row = entity.data.as_row().expect("a table row");
                let id = row.get_field("id").and_then(Value::as_integer);
                let body = row.get_field("body").and_then(Value::as_text);
                rows.push((id.expect("id"), body.expect("body").to_string()));
                true
            })
            .expect("read every row");
        rows.sort_unstable();
        rows
    }

    fn change_rows(runtime: &RedDBRuntime, between: impl Fn()) {
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        };
        run("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
        run("INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
        run("UPDATE notes SET body = 'B' WHERE id = 2");
        run("DELETE FROM notes WHERE id = 3");
        between();
        run("UPDATE notes SET body = 'A' WHERE id = 1");
        run("DELETE FROM notes WHERE id = 4");
        run("INSERT INTO notes (id, body) VALUES (5, 'e')");
        run("BEGIN");
        run("INSERT INTO notes (id, body) VALUES (6, 'f')");
        run("DELETE FROM notes WHERE id = 5");
        run("ROLLBACK");
    }

    fn expected() -> Vec<(i64, String)> {
        [(1, "A"), (2, "B"), (5, "e")]
            .map(|(id, body)| (id, body.to_string()))
            .to_vec()
    }

    #[test]
    fn b321_dump_rows_are_the_current_ones_on_disk_and_in_memory() {
        let directory = tempfile::tempdir().expect("fixture");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join("dump.rdb"))
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .expect("runtime")
        };
        let runtime = open();
        change_rows(&runtime, || {
            runtime.checkpoint().expect("checkpoint");
            let store = runtime.db().store();
            let manager = store.get_collection("notes").expect("notes");
            assert!(
                manager.query_all(|_| true).is_empty(),
                "the checkpoint must move the rows to disk for this test"
            );
        });
        assert_eq!(rows(&runtime), expected());
        runtime.checkpoint().expect("checkpoint");
        assert_eq!(rows(&runtime), expected());
        drop(runtime);
        assert_eq!(rows(&open()), expected());
    }

    #[test]
    fn b321_dump_rows_without_a_database_file() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        change_rows(&runtime, || {});
        assert_eq!(rows(&runtime), expected());
    }

    #[test]
    fn b321_dump_rows_leave_out_expired_ones_and_can_stop() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'a')",
            "INSERT INTO notes (id, body) VALUES (2, 'b') WITH TTL 1 ms",
            "INSERT INTO notes (id, body) VALUES (3, 'c') WITH TTL 1 h",
        ] {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(rows(&runtime), [(1, "a".to_string()), (3, "c".to_string())]);
        let mut visited = 0;
        runtime
            .for_each_dump_row("notes", |_| {
                visited += 1;
                false
            })
            .expect("stop after one row");
        assert_eq!(visited, 1);
        assert!(runtime.for_each_dump_row("missing", |_| true).is_err());
    }
}
