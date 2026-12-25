//! Short statements that run on the network thread of their connection.
//!
//! A statement that may wait gives its network thread to the other connections
//! first, which costs two changes of thread. A `BEGIN` or a lookup by key takes
//! less time than that. Such a statement starts at once, and gives the thread
//! away with [`wait`] only where it really has to wait.

use super::RedDBRuntime;
use std::cell::Cell;

thread_local! {
    static DIRECT: Cell<bool> = const { Cell::new(false) };
}

struct Restore(bool);

impl Restore {
    fn set(direct: bool) -> Self {
        Self(DIRECT.with(|now| now.replace(direct)))
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        DIRECT.with(|now| now.set(self.0));
    }
}

/// Runs `statement` on this network thread, or as `other` does if this thread
/// can't be given away later.
#[cfg(not(target_family = "wasm"))]
pub(crate) fn run<T, F: FnOnce() -> T>(statement: F, other: impl FnOnce(F) -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|handle| handle.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => {
            let _direct = Restore::set(true);
            statement()
        }
        _ => other(statement),
    }
}

/// Whether the running statement holds a network thread.
pub(crate) fn is_direct() -> bool {
    DIRECT.with(Cell::get)
}

/// Runs `work`, which can take long or wait for another connection. Network
/// messages go on meanwhile.
pub(crate) fn wait<T>(work: impl FnOnce() -> T) -> T {
    if !is_direct() {
        return work();
    }
    let _waiting = Restore::set(false);
    #[cfg(not(target_family = "wasm"))]
    {
        tokio::task::block_in_place(work)
    }
    #[cfg(target_family = "wasm")]
    {
        work()
    }
}

impl RedDBRuntime {
    /// Whether `query` is a `BEGIN` that may run with [`run`]. All the places
    /// where it can wait use [`wait`].
    pub(crate) fn begins_directly(&self, query: &str) -> bool {
        matches!(
            super::transaction_text::plain_transaction_command(query),
            Some(reddb_rql::ast::TxnControl::Begin(_))
        ) && !self.has_cluster_coordinator()
            && self.policy_to_wait_for().is_none()
            && !self.inner.query_audit.has_rules()
    }

    /// Whether lookups by key may run with [`run`]. In a cluster and on a
    /// primary they can wait for a message from another server.
    pub(crate) fn looks_up_directly(&self) -> bool {
        !self.has_cluster_coordinator() && self.primary_replication().is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::mvcc::set_current_connection_id;
    use std::time::Duration;

    /// Runs `test` on the only network thread of a server.
    fn on_a_network_thread(test: impl std::future::Future<Output = ()> + Send + 'static) {
        let network = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_stack_size(8 * 1024 * 1024)
            .enable_all()
            .build()
            .expect("network threads");
        network.block_on(async { tokio::spawn(test).await.expect("test") });
    }

    #[test]
    fn only_a_plain_begin_starts_directly() {
        let runtime = RedDBRuntime::in_memory().expect("server");
        for query in ["BEGIN", " begin work", "START TRANSACTION"] {
            assert!(runtime.begins_directly(query), "{query}");
        }
        for query in [
            "COMMIT",
            "ROLLBACK",
            "BEGIN; SELECT 1",
            "BEGIN READ ONLY",
            "SELECT 1",
        ] {
            assert!(!runtime.begins_directly(query), "{query}");
        }
    }

    /// A `BEGIN` that meets a busy store lets the messages of the others go on.
    #[test]
    fn a_begin_that_waits_gives_its_network_thread_away() {
        on_a_network_thread(async {
            let runtime = RedDBRuntime::in_memory().expect("server");
            let store = runtime.db().store();
            let (held, is_held) = std::sync::mpsc::channel();
            let (free, freed) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn(move || {
                let _publication = store.vault_publication_lock.lock();
                held.send(()).expect("held");
                freed.recv_timeout(Duration::from_secs(60)).is_ok()
            });
            is_held.recv().expect("held");
            // Only a message on another network thread ends the wait.
            tokio::spawn(async move { free.send(()) });
            set_current_connection_id(7001);
            let begun = run(|| runtime.execute_query("BEGIN"), |begin| begin());
            begun.expect("BEGIN");
            assert!(!is_direct());
            assert!(holder.join().expect("holder"), "the message did not come");
            set_current_connection_id(7001);
            runtime.execute_query("ROLLBACK").expect("ROLLBACK");
        });
    }

    #[test]
    fn a_wait_ends_where_it_began() {
        assert!(!is_direct());
        wait(|| assert!(!is_direct()));
        on_a_network_thread(async {
            run(
                || {
                    assert!(is_direct());
                    wait(|| {
                        assert!(!is_direct());
                        wait(|| assert!(!is_direct()));
                    });
                    assert!(is_direct());
                },
                |_| panic!("not on a network thread"),
            );
            assert!(!is_direct());
        });
    }
}
