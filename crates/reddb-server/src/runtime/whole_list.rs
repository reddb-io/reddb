//! A call with a list stores every item of it or none (B-1074).
//!
//! Some kinds of items have no writer for many of them, so a call stores them
//! one after the other. The items then share one transaction, or one savepoint
//! if the caller has a transaction open.

use super::execution_context::current_connection_id;
use super::request_connection::RequestConnection;
use super::transactional_replication::MAX_PENDING_RECORDS;
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};

/// Takes back the items of a list that was not committed, also after a panic.
struct OpenList<'a> {
    runtime: &'a RedDBRuntime,
    connection: u64,
}

impl Drop for OpenList<'_> {
    fn drop(&mut self) {
        if self.runtime.connection_in_transaction(self.connection) {
            if let Err(error) = self.runtime.rollback_connection(self.connection) {
                tracing::error!(%error, "could not take back the items of a refused list");
            }
        }
    }
}

impl RedDBRuntime {
    /// Runs `write`, which stores a list of `count` items with SQL statements.
    /// If it returns an error, none of the items stays. The outer error is one
    /// of the list as a whole: it is too large, or it could not be committed.
    pub(crate) fn store_whole_list<T, E>(
        &self,
        count: usize,
        write: impl FnOnce() -> Result<T, E>,
    ) -> RedDBResult<Result<T, E>> {
        self.check_batch_size(count)?;
        // The owners of the rows don't know a transaction of this server.
        #[cfg(not(target_family = "wasm"))]
        let elsewhere = self.has_cluster_coordinator()
            && !crate::cluster::live_coordinator::in_cluster_local_exec();
        #[cfg(target_family = "wasm")]
        let elsewhere = false;
        if count < 2 || elsewhere {
            return Ok(write());
        }
        // The replicas get the items of a transaction together.
        if count > MAX_PENDING_RECORDS && self.primary_replication().is_some() {
            return Err(RedDBError::InvalidOperation(format!(
                "the list has {count} items, and a server with replicas stores at most \
                 {MAX_PENDING_RECORDS} in one call"
            )));
        }

        // Callers without a connection must not share a transaction.
        let _request = (current_connection_id() == 0).then(|| RequestConnection::enter(self));
        let connection = current_connection_id();
        if self.connection_in_transaction(connection) {
            self.execute_query("SAVEPOINT red_whole_list")?;
            let result = write();
            if result.is_err() {
                self.execute_query("ROLLBACK TO SAVEPOINT red_whole_list")?;
            }
            self.execute_query("RELEASE SAVEPOINT red_whole_list")?;
            return Ok(result);
        }
        self.execute_query("BEGIN")?;
        let _open = OpenList {
            runtime: self,
            connection,
        };
        let result = write();
        if result.is_ok() {
            self.execute_query("COMMIT")?;
        }
        Ok(result)
    }

    /// [`Self::store_whole_list`] for a `write` that calls the writers of the
    /// entities itself. A statement collects its log records, they do not.
    pub(crate) fn store_whole_entity_list<T, E>(
        &self,
        count: usize,
        write: impl FnOnce() -> Result<T, E>,
    ) -> RedDBResult<Result<T, E>> {
        if count < 2 {
            return self.store_whole_list(count, write);
        }
        let mut refused = None;
        let stored = self.store_whole_list(count, || {
            self.with_deferred_store_wal_if_transaction(|| {
                write().map_err(|error| {
                    refused = Some(error);
                    RedDBError::InvalidOperation("an item of the list was refused".to_string())
                })
            })
        })?;
        match refused {
            Some(error) => Ok(Err(error)),
            None => stored.map(Ok),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RedDBOptions;

    #[test]
    fn a_list_that_is_too_large_for_the_replicas_is_refused_before_its_first_item() {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_replication(crate::replication::ReplicationConfig::primary());
        let primary = RedDBRuntime::with_options(options).expect("primary");
        let store = |runtime: &RedDBRuntime, count| {
            let mut started = false;
            let stored = runtime.store_whole_list(count, || {
                started = true;
                Ok::<_, RedDBError>(())
            });
            assert_eq!(started, stored.is_ok());
            stored.map(|_| ()).map_err(|error| error.to_string())
        };
        assert_eq!(store(&primary, MAX_PENDING_RECORDS), Ok(()));
        let refused = store(&primary, MAX_PENDING_RECORDS + 1).expect_err("too large");
        assert!(refused.contains("65536"), "{refused}");
        let alone = RedDBRuntime::in_memory().expect("runtime");
        assert_eq!(store(&alone, MAX_PENDING_RECORDS + 1), Ok(()));
    }

    #[test]
    fn a_panic_takes_the_items_back() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE t (id INT)")
            .expect("table");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.store_whole_list(2, || -> Result<(), RedDBError> {
                runtime.execute_query("INSERT INTO t (id) VALUES (1)")?;
                panic!("the second item");
            })
        }));
        assert!(panicked.is_err());
        let rows = runtime.execute_query("SELECT * FROM t").expect("rows");
        assert!(rows.result.records.is_empty());
    }
}
