//! A connection number for each HTTP request and each gRPC call.
//!
//! Transactions, savepoints and advisory locks belong to a connection number.
//! These requests have no session, so each one gets a number of its own. The
//! writes of one request then never join the transaction of another, and a
//! `ROLLBACK` removes only its own.

use std::sync::atomic::{AtomicU64, Ordering};

use super::execution_context::{current_connection_id, set_current_connection_id};
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};

/// No other kind of connection uses this range: pooled and stdio connections
/// count up from small numbers, PostgreSQL ones from `0x5047 << 48`, and batch
/// transactions count down from `u64::MAX`.
const FIRST: u64 = 0x5251 << 48;
const LAST: u64 = FIRST | (u64::MAX >> 16);

const LEFT_OPEN: &str = "rolled back: this request ended with an open transaction, \
     and a transaction cannot continue in the next HTTP or gRPC request. \
     Send BEGIN ... COMMIT in one gRPC BatchQuery or MCP batch, \
     or use RedWire or the PostgreSQL port";

/// Runs one request under its own connection number. When the request ends, also
/// after an error or a panic, its open transaction is rolled back and its
/// advisory locks are released.
pub(crate) struct RequestConnection<'a> {
    runtime: &'a RedDBRuntime,
    id: u64,
    previous: u64,
}

impl<'a> RequestConnection<'a> {
    pub(crate) fn enter(runtime: &'a RedDBRuntime) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(FIRST);
        let previous = current_connection_id();
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        set_current_connection_id(id);
        Self {
            runtime,
            id,
            previous,
        }
    }
}

impl Drop for RequestConnection<'_> {
    fn drop(&mut self) {
        if self.runtime.connection_in_transaction(self.id) {
            if let Err(error) = self.runtime.rollback_connection(self.id) {
                tracing::error!(%error, "could not roll back the transaction of a finished request");
            }
        }
        crate::auth::locks::global().release_all(self.id);
        set_current_connection_id(self.previous);
    }
}

/// The connection for state that outlives a transaction, such as the
/// checked-out branch. A request cannot keep any for the next one, so all
/// requests share connection 0.
pub(crate) fn lasting_connection_id() -> u64 {
    match current_connection_id() {
        FIRST..=LAST => 0,
        id => id,
    }
}

impl RedDBRuntime {
    /// A request must not answer "ok" for a transaction that ends with it. Call
    /// this once all its statements have run, inside its [`RequestConnection`]:
    /// it rolls back a transaction that is still open and returns the error.
    pub(crate) fn refuse_open_transaction(&self) -> RedDBResult<()> {
        let connection = current_connection_id();
        if !self.connection_in_transaction(connection) {
            return Ok(());
        }
        self.rollback_connection(connection)?;
        Err(RedDBError::InvalidOperation(LEFT_OPEN.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;

    fn runtime() -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
            .expect("table");
        runtime
    }

    fn ids(runtime: &RedDBRuntime) -> usize {
        let rows = runtime.execute_query("SELECT id FROM orders");
        rows.expect("orders").result.records.len()
    }

    #[test]
    fn an_unfinished_request_loses_only_its_own_writes() {
        let runtime = runtime();
        let before = current_connection_id();
        {
            let _request = RequestConnection::enter(&runtime);
            runtime.execute_query("BEGIN").expect("begin");
            runtime
                .execute_query("INSERT INTO orders (id) VALUES (1)")
                .expect("own row");
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let _other = RequestConnection::enter(&runtime);
                    assert_eq!(ids(&runtime), 0, "the row is not committed");
                    runtime
                        .execute_query("INSERT INTO orders (id) VALUES (2)")
                        .expect("row of another request");
                    runtime.refuse_open_transaction().expect("autocommit");
                });
            });
            let error = runtime.refuse_open_transaction().expect_err("left open");
            assert!(error.to_string().contains("BatchQuery"), "{error}");
            runtime.refuse_open_transaction().expect("rolled back");
        }
        assert_eq!(current_connection_id(), before);
        assert_eq!(ids(&runtime), 1, "only the committed row is left");
        assert!(!runtime.inner.transaction_state.has_active_transactions());
    }

    #[test]
    fn a_panicking_request_rolls_back() {
        let runtime = runtime();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _request = RequestConnection::enter(&runtime);
            runtime.execute_query("BEGIN").expect("begin");
            runtime
                .execute_query("INSERT INTO orders (id) VALUES (1)")
                .expect("row");
            panic!("handler failed");
        }));
        assert!(panicked.is_err());
        assert_eq!(ids(&runtime), 0);
        assert!(!runtime.inner.transaction_state.has_active_transactions());
    }

    #[test]
    fn an_advisory_lock_ends_with_its_request() {
        let runtime = runtime();
        let key = 297_001;
        let locks = crate::auth::locks::global();
        {
            let _request = RequestConnection::enter(&runtime);
            runtime
                .execute_query(&format!("SELECT pg_advisory_lock({key})"))
                .expect("lock");
            assert!(!locks.try_acquire(key, 1), "another client must wait");
        }
        assert!(locks.try_acquire(key, 1));
        assert!(locks.release(key, 1));
    }

    #[test]
    fn requests_share_one_checkout() {
        let runtime = runtime();
        runtime
            .execute_query("ALTER TABLE orders SET VERSIONED = true")
            .expect("versioned");
        let in_request = |sql: &str| {
            let _request = RequestConnection::enter(&runtime);
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        in_request("INSERT INTO orders (id) VALUES (1)");
        in_request("CHECKPOINT 'first'");
        in_request("CREATE BRANCH 'draft'");
        in_request("CHECKOUT draft");
        in_request("INSERT INTO orders (id) VALUES (2)");
        let rows = |sql: &str| in_request(sql).result.records.len();
        assert_eq!(rows("SELECT id FROM orders"), 2, "still on the branch");
        in_request("CHECKOUT main");
        assert_eq!(
            rows("SELECT id FROM orders"),
            1,
            "the row stayed on the branch"
        );
    }
}
