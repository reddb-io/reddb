//! Statements on an almost full disk (B-1151). `store::disk_room` says how much
//! room there is. Here a statement is refused, or a save makes the room.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::write_gate::WriteKind;
use super::RedDBRuntime;
use crate::api::RedDBResult;
use crate::storage::unified::store::disk_room::{NoRoom, RoomUse};
use crate::storage::UnifiedStore;

/// A save that made too little room is not repeated by each statement.
const BETWEEN_SAVES: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct RoomOnDisk {
    /// When the last save for room ended. Held during a save.
    last_save: Mutex<Option<Instant>>,
}

impl RedDBRuntime {
    pub(super) fn check_room_on_disk(&self, kind: WriteKind) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let room_use = kind.room_use();
        let mut answer = store.check_disk_room(room_use);
        if answer.is_err() && room_use == RoomUse::Takes && store.a_save_makes_disk_room() {
            self.save_for_room(&store);
            answer = store.check_disk_room(room_use);
        }
        match answer {
            Ok(()) => {
                if room_use == RoomUse::Takes && store.set_refusing_for_disk_room(false) {
                    tracing::info!("the disk has room again; writes go on");
                }
                Ok(())
            }
            Err(no_room) => {
                if store.set_refusing_for_disk_room(true) {
                    tracing::warn!("writes are refused: {no_room}");
                }
                Err(no_room.into())
            }
        }
    }

    /// For changes that come from another server. A copy without room doesn't
    /// take them, so they are not confirmed and are sent again. The caller holds
    /// no lock, because this can save.
    ///
    /// The owner refuses new rows at the upper limit. A copy takes all changes
    /// until the lower one, because a `DELETE` can be among them.
    pub(crate) fn check_room_for_copy(&self) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if store.check_disk_room(RoomUse::Takes).is_err() && store.a_save_makes_disk_room() {
            self.save_for_room(&store);
        }
        self.check_room_on_disk(WriteKind::Delete)
    }

    /// Whether [`Self::check_room_for_copy`] has something to do.
    pub(super) fn lacks_room_for_copy(&self) -> bool {
        let store = self.inner.db.snapshot().store();
        store.check_disk_room(RoomUse::Takes).is_err()
    }

    /// Why a statement that needs room would be refused now.
    pub(super) fn no_room_on_disk(&self) -> Option<NoRoom> {
        let store = self.inner.db.snapshot().store();
        let no_room = store.check_disk_room(RoomUse::Takes).err()?;
        (!store.a_save_makes_disk_room()).then_some(no_room)
    }

    fn save_for_room(&self, store: &Arc<UnifiedStore>) {
        if self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready || !store.is_paged() {
            return;
        }
        // The save would wait for what this thread holds. The next statement
        // finds the room.
        let holds_locks = store.vault_publication_lock.is_owned_by_current_thread()
            || UnifiedStore::deferred_store_wal_capture_active()
            || self.current_xid().is_some();
        if !holds_locks {
            return self.save_for_room_once();
        }
        if self.inner.room_on_disk.last_save.is_locked() {
            return;
        }
        let runtime = self.clone();
        let started = std::thread::Builder::new()
            .name("red-room".into())
            .spawn(move || runtime.save_for_room_once());
        if let Err(error) = started {
            tracing::warn!(%error, "no thread for a save that makes room on the disk");
        }
    }

    /// Others that need room wait here for the one save.
    fn save_for_room_once(&self) {
        let mut last = self.inner.room_on_disk.last_save.lock();
        let store = self.inner.db.snapshot().store();
        if last.is_some_and(|ended| ended.elapsed() < BETWEEN_SAVES)
            || store.check_disk_room(RoomUse::Takes).is_ok()
        {
            return;
        }
        if let Err(error) = self.checkpoint_local() {
            tracing::warn!(%error, "a save that makes room on the disk failed");
        }
        store.look_at_the_disk_again();
        *last = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBError;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role};
    use crate::health::HealthState;
    use crate::runtime::masking::tests::as_user;
    use crate::storage::unified::store::disk_room::DISK_RESERVE_BYTES;
    use crate::{RedDBOptions, StorageDeployPreset};
    use std::path::Path;

    const MB: u64 = 1 << 20;

    /// A long text that takes about 700 KB in the log, also after it was
    /// compressed.
    fn long_text() -> String {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut text = String::with_capacity(900_000);
        while text.len() < 900_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            text.push(char::from(b'0' + (state >> 58) as u8));
        }
        text.replace('\\', "x")
    }

    fn open(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile"),
        )
        .expect("runtime")
    }

    fn rows(runtime: &RedDBRuntime) -> Vec<i64> {
        let answer = runtime
            .execute_query("SELECT id FROM t ORDER BY id")
            .expect("rows");
        let records = answer.result.records.iter();
        records
            .map(|row| match row.get("id") {
                Some(reddb_types::Value::Integer(id)) => *id,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    fn refused(runtime: &RedDBRuntime, sql: &str) {
        match runtime.execute_query(sql) {
            Err(RedDBError::QuotaExceeded(text)) => {
                assert!(text.starts_with("storage:disk_space:"), "{sql}: {text}");
            }
            other => panic!("{sql}: {other:?}"),
        }
    }

    #[test]
    fn writes_stop_before_the_disk_is_full_and_go_on_by_themselves() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("full.rdb");
        let runtime = open(&path);
        let store = runtime.db().store();
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        run("CREATE TABLE t (id INTEGER, n INTEGER)");
        run("CREATE TABLE gone (id INTEGER)");
        run("INSERT INTO t (id, n) VALUES (1, 0), (2, 0), (3, 0)");

        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 8 * 5 - 1));
        for sql in [
            "INSERT INTO t (id, n) VALUES (4, 0)",
            "UPDATE t SET n = 1 WHERE id = 1",
            "CREATE TABLE more (id INTEGER)",
            "CREATE INDEX t_n ON t (n)",
            "KV PUT settings.a = 1",
        ] {
            refused(&runtime, sql);
        }
        assert_eq!(rows(&runtime), [1, 2, 3]);
        let status = runtime.probe_status();
        assert_eq!(status.health.state, HealthState::Degraded);
        assert!(status.health.allows_serving_traffic() && !status.is_ready());
        assert!(status.readiness.query && !status.readiness.write);

        // A little more room is not enough to go on.
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES + MB));
        refused(&runtime, "INSERT INTO t (id, n) VALUES (4, 0)");

        // What makes room still works.
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 8 * 5 - 1));
        run("DELETE FROM t WHERE id = 1");
        run("DROP TABLE gone");
        runtime.checkpoint().expect("a save has its own room");
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 2 - 1));
        refused(&runtime, "DELETE FROM t WHERE id = 2");
        assert_eq!(rows(&runtime), [2, 3]);

        // No restart, and nothing of the refused statements is there.
        store.set_free_disk_for_test(Some(1024 * MB));
        assert!(runtime.probe_status().is_ready());
        run("INSERT INTO t (id, n) VALUES (4, 0)");
        run("DROP TABLE IF EXISTS more");
        run("CREATE TABLE more (id INTEGER)");
        assert_eq!(rows(&runtime), [2, 3, 4]);
        drop((store, runtime));
        assert_eq!(rows(&open(&path)), [2, 3, 4]);
    }

    /// The owner refuses new rows first. So what a copy gets between the two
    /// limits can be a `DELETE`, and it must not wait for room.
    #[test]
    fn a_copy_takes_changes_until_the_lower_limit() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("copy.rdb"));
        let store = runtime.db().store();
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 8 * 5 - 1));
        refused(&runtime, "CREATE TABLE t (id INTEGER)");
        assert!(runtime.lacks_room_for_copy());
        runtime.check_room_for_copy().expect("room for a DELETE");
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 2 - 1));
        assert!(runtime.check_room_for_copy().is_err());
        store.set_free_disk_for_test(None);
        assert!(!runtime.lacks_room_for_copy());
        runtime.check_room_for_copy().expect("room");
    }

    /// Between the two limits, what takes data away or shuts somebody out.
    #[test]
    fn removing_and_shutting_out_work_longer_than_adding() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("less.rdb"));
        let store = runtime.db().store();
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        for sql in [
            "CREATE TABLE t (id INTEGER, owner TEXT)",
            "INSERT INTO t (id, owner) VALUES (1, 'a')",
            "CREATE MATERIALIZED VIEW some AS SELECT id FROM t",
            "CREATE VIEW names AS SELECT owner FROM t",
            "CREATE SCHEMA old",
            "CREATE SEQUENCE ids",
            "CREATE QUEUE jobs",
            "QUEUE GROUP CREATE jobs workers",
            "QUEUE PUSH jobs 'a'",
            "QUEUE PUSH jobs 'b'",
        ] {
            run(sql);
        }
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("administrator");
        auth.create_user("reader", "reader-pw", Role::Read)
            .expect("reader");
        runtime.set_auth_store(auth);
        let as_admin = |sql: &str| as_user("admin", Role::Admin, || run(sql));
        as_admin("GRANT INSERT ON TABLE t TO reader");

        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 8 * 5 - 1));
        for sql in [
            "QUEUE PUSH jobs 'c'",
            "CREATE VIEW more AS SELECT id FROM t",
            "CREATE SCHEMA more",
            "CREATE SEQUENCE more",
            "CREATE QUEUE more",
        ] {
            refused(&runtime, sql);
        }
        let read = run("QUEUE READ jobs GROUP workers CONSUMER one COUNT 1");
        let message = read.result.records[0].get("message_id").expect("message");
        run(&format!(
            "QUEUE ACK jobs GROUP workers '{}'",
            message.plain_text()
        ));
        for sql in [
            "QUEUE PURGE jobs",
            "CREATE POLICY nobody ON t FOR SELECT USING (owner = 'x')",
            "DROP POLICY nobody ON t",
            "DROP VIEW names",
            "DROP MATERIALIZED VIEW some",
            "DROP SCHEMA old",
            "DROP SEQUENCE ids",
            "DROP QUEUE jobs",
        ] {
            run(sql);
        }
        as_admin("REVOKE INSERT ON TABLE t FROM reader");
    }

    #[test]
    fn a_save_without_room_changes_nothing_and_can_be_repeated() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("save.rdb");
        let runtime = open(&path);
        let store = runtime.db().store();
        runtime
            .execute_query("CREATE TABLE t (id INTEGER)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO t (id) VALUES (1), (2)")
            .expect("rows");
        store.set_free_disk_for_test(Some(1));
        for _ in 0..3 {
            let error = runtime.checkpoint().expect_err("no room").to_string();
            assert!(error.contains("the disk is almost full"), "{error}");
        }
        assert_eq!(store.write_failure(), None, "no restart is needed");
        assert_eq!(rows(&runtime), [1, 2]);
        store.set_free_disk_for_test(None);
        runtime.checkpoint().expect("checkpoint");
        runtime
            .execute_query("INSERT INTO t (id) VALUES (3)")
            .expect("row");
        drop((store, runtime));
        assert_eq!(rows(&open(&path)), [1, 2, 3]);
    }

    /// The statement is allowed, but its rows are more than the disk takes.
    #[test]
    fn a_large_transaction_is_taken_back_when_it_does_not_fit() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("large.rdb");
        let runtime = open(&path);
        let store = runtime.db().store();
        let run = |sql: &str| runtime.execute_query(sql);
        run("CREATE TABLE t (id INTEGER, v TEXT)").expect("table");
        run("INSERT INTO t (id, v) VALUES (1, 'a')").expect("row");
        let text = long_text();
        run("BEGIN").expect("begin");
        for id in 2..42 {
            run(&format!("INSERT INTO t (id, v) VALUES ({id}, '{text}')")).expect("row");
        }
        // 27 MB of rows need 80, beside the half of the reserve.
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES + 32 * MB));
        let error = run("COMMIT").expect_err("no room").to_string();
        assert!(error.contains("the disk is almost full"), "{error}");
        let _ = run("ROLLBACK");
        assert_eq!(rows(&runtime), [1]);
        run("INSERT INTO t (id, v) VALUES (2, 'b')").expect("a small one fits");
        assert_eq!(rows(&runtime), [1, 2]);
        drop((store, runtime));
        assert_eq!(rows(&open(&path)), [1, 2]);
    }

    /// The file doesn't get smaller, but the next rows use its free pages.
    #[test]
    fn deleted_rows_are_room_for_new_ones() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("again.rdb"));
        let store = runtime.db().store();
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(60)]))
        };
        run("CREATE TABLE t (id INTEGER, v TEXT)");
        run("CREATE TABLE old (id INTEGER, v TEXT)");
        let text = long_text();
        for id in 0..70 {
            run(&format!("INSERT INTO old (id, v) VALUES ({id}, '{text}')"));
        }
        runtime.checkpoint().expect("saved");
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES - 8 * MB));
        refused(&runtime, "INSERT INTO t (id, v) VALUES (1, 'a')");
        run("DROP TABLE old");
        runtime.checkpoint().expect("saved");
        run("INSERT INTO t (id, v) VALUES (1, 'a')");
        // The log needs some room all the same.
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 2));
        refused(&runtime, "INSERT INTO t (id, v) VALUES (2, 'a')");
        run("DELETE FROM t WHERE id = 1");
    }

    /// Each of them would fit alone.
    #[test]
    fn many_large_writes_do_not_take_the_same_room() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("many.rdb"));
        let store = runtime.db().store();
        store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES + 32 * MB));
        // 64 MB beside the half of the reserve, and each needs 30.
        let take = || store.take_disk_room_for_rows(10 * MB);
        let first = take().expect("room").expect("a paged store");
        let second = take().expect("room").expect("a paged store");
        assert!(take().is_err());
        assert!(store.take_disk_room_for_rows(MB / 16).is_ok(), "small");
        // A new statement leaves them their room.
        assert!(store.check_disk_room(RoomUse::Takes).is_err());
        assert!(store.check_disk_room(RoomUse::Frees).is_ok());
        drop(first);
        drop(take().expect("room again"));
        drop(second);
        assert!(store.check_disk_room(RoomUse::Takes).is_ok());
    }

    /// The log would need the room that is left. A save gives it back, also
    /// when the only client is in a transaction.
    #[test]
    fn a_long_log_is_saved_before_the_room_is_gone() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = open(&folder.path().join("log.rdb"));
        let store = runtime.db().store();
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(60)]))
        };
        store.set_disk_reserve(MB);
        run("CREATE TABLE t (id INTEGER, v TEXT)");
        let text = long_text();
        let fill = |from: i64| {
            for id in from..from + 11 {
                run(&format!("INSERT INTO t (id, v) VALUES ({id}, '{text}')"));
            }
        };
        fill(0);
        let before = store.wal_bytes();
        assert!(before > 6 * MB, "{before}");
        store.set_free_disk_for_test(Some(10 * MB));
        run("INSERT INTO t (id, v) VALUES (100, 'a')");
        let after = store.wal_bytes();
        assert!(after < MB, "{before} then {after}");

        store.set_free_disk_for_test(None);
        fill(11);
        *runtime.inner.room_on_disk.last_save.lock() = None;
        run("BEGIN");
        store.set_free_disk_for_test(Some(10 * MB));
        let until = Instant::now() + Duration::from_secs(60);
        while let Err(error) = runtime.execute_query("INSERT INTO t (id, v) VALUES (101, 'b')") {
            assert!(Instant::now() < until, "{error}");
            std::thread::sleep(Duration::from_millis(20));
        }
        run("COMMIT");
        assert_eq!(rows(&runtime).len(), 24);
    }
}
