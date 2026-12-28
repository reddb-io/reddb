//! Span helpers that pull connection / transaction / tenant / auth
//! context out of the runtime thread-locals and attach them to a
//! `tracing::Span`. Any log emitted while the span is entered picks
//! up these fields automatically — the caller never has to pass
//! `conn_id` / `xid` / `tenant` as parameters down through the call
//! graph.
//!
//! Usage:
//! ```rust
//! use reddb_server::telemetry::span;
//! let _g = span::query_span().entered();
//! // Events emitted here inherit the query span.
//! ```

use std::cell::RefCell;
use std::sync::Arc;

use parking_lot::Mutex;
use tracing::Span;

use crate::runtime::mvcc::{current_connection_id, current_tenant};

/// The span of the statements of one connection. A new span costs more than
/// many statements do, and the next statement nearly always has the same fields.
#[derive(Debug, Default)]
pub(crate) struct ConnectionLog {
    kept: Mutex<Option<KeptSpan>>,
}

#[derive(Debug)]
struct KeptSpan {
    conn_id: u64,
    tenant: Option<String>,
    span: Span,
}

thread_local! {
    static CONNECTION_LOG: RefCell<Option<Arc<ConnectionLog>>> = const { RefCell::new(None) };
}

/// Statements of this thread belong to the connection of the log until the
/// guard is dropped.
pub(crate) struct ConnectionLogGuard(Option<Arc<ConnectionLog>>);

impl ConnectionLog {
    pub(crate) fn enter(log: Option<Arc<Self>>) -> ConnectionLogGuard {
        ConnectionLogGuard(CONNECTION_LOG.with(|current| current.replace(log)))
    }

    fn span(&self) -> Span {
        let (conn_id, tenant) = (current_connection_id(), current_tenant());
        let mut kept = self.kept.lock();
        if let Some(kept) = &*kept {
            if kept.conn_id == conn_id && kept.tenant == tenant {
                return kept.span.clone();
            }
        }
        // It outlives the statement, so it can't be a part of another span.
        let span = tracing::info_span!(
            parent: None,
            "query",
            conn_id,
            tenant = tenant.as_deref().unwrap_or_default(),
        );
        *kept = Some(KeptSpan {
            conn_id,
            tenant,
            span: span.clone(),
        });
        span
    }
}

impl Drop for ConnectionLogGuard {
    fn drop(&mut self) {
        CONNECTION_LOG.with(|current| *current.borrow_mut() = self.0.take());
    }
}

/// Span wrapping a single `execute_query` call. Stamps the current connection id
/// and the tenant that counts for this statement, so every downstream event
/// (filter eval, scan, CDC emit, error) inherits correlation context.
///
/// The query itself stays out of it, to avoid PII leakage into logs.
pub fn query_span() -> Span {
    if let Some(log) = CONNECTION_LOG.with(|current| current.borrow().clone()) {
        return log.span();
    }
    tracing::info_span!(
        "query",
        conn_id = current_connection_id(),
        tenant = current_tenant().unwrap_or_default(),
    )
}

/// Span for a new wire/gRPC/HTTP connection. Call at accept time so
/// every log inside that connection's lifetime carries the remote
/// peer and transport kind.
pub fn connection_span(transport: &'static str, peer: impl std::fmt::Display) -> Span {
    tracing::info_span!(
        "conn",
        transport = transport,
        peer = %peer,
    )
}

/// Span for a listener bind — emits once at startup to mark the
/// transport as ready.
pub fn listener_span(transport: &'static str, bind: impl std::fmt::Display) -> Span {
    tracing::info_span!(
        "listener",
        transport = transport,
        bind = %bind,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::{Role, UserId};
    use crate::runtime::execution_context as context;
    use crate::RedDBRuntime;
    use std::collections::HashMap;

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

    #[derive(Default)]
    struct Log {
        names: HashMap<u64, String>,
        entered: Vec<String>,
        created: usize,
    }

    /// The statements that were logged, as `conn_id/tenant`, and the number of
    /// spans that this took.
    #[derive(Clone, Default)]
    struct Seen(Arc<Mutex<Log>>);

    #[derive(Default)]
    struct Fields(HashMap<&'static str, String>);

    impl Visit for Fields {
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name(), value.to_string());
        }
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name(), format!("{value:?}"));
        }
    }

    impl<S: tracing::Subscriber> Layer<S> for Seen {
        fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, _: Context<'_, S>) {
            if attributes.metadata().name() != "query" {
                return;
            }
            let mut fields = Fields::default();
            attributes.record(&mut fields);
            let name = format!("{}/{}", fields.0["conn_id"], fields.0["tenant"]);
            let mut log = self.0.lock();
            log.names.insert(id.into_u64(), name);
            log.created += 1;
        }
        fn on_enter(&self, id: &Id, _: Context<'_, S>) {
            let mut log = self.0.lock();
            if let Some(name) = log.names.get(&id.into_u64()).cloned() {
                log.entered.push(name);
            }
        }
    }

    impl Seen {
        fn take(&self) -> (Vec<String>, usize) {
            let mut log = self.0.lock();
            (
                std::mem::take(&mut log.entered),
                std::mem::take(&mut log.created),
            )
        }
    }

    fn logged(test: impl FnOnce(&RedDBRuntime, &Seen)) {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let seen = Seen::default();
        let subscriber = tracing_subscriber::registry().with(seen.clone());
        tracing::subscriber::with_default(subscriber, || {
            context::set_current_connection_id(7);
            context::set_current_tenant("a".to_string());
            test(&runtime, &seen);
            context::clear_current_auth_identity();
            context::clear_current_tenant();
            context::clear_current_connection_id();
        });
    }

    fn run(runtime: &RedDBRuntime, statements: &[&str]) {
        for sql in statements {
            runtime.execute_query(sql).expect(sql);
        }
    }

    #[test]
    fn a_local_tenant_counts_until_the_end_of_its_transaction() {
        logged(|runtime, seen| {
            let _log = ConnectionLog::enter(Some(Arc::default()));
            run(runtime, &["SELECT 1", "BEGIN", "SELECT 2"]);
            assert_eq!(seen.take(), (vec!["7/a".to_string(); 3], 1));
            run(runtime, &["SET LOCAL TENANT 'b'", "SELECT 3"]);
            assert_eq!(seen.take().0.last().unwrap(), "7/b");
            run(runtime, &["COMMIT"]);
            seen.take();
            run(runtime, &["SELECT 4"]);
            assert_eq!(seen.take().0, ["7/a"]);
        });
    }

    #[test]
    fn another_tenant_and_role_count_for_their_statement_only() {
        logged(|runtime, seen| {
            let _log = ConnectionLog::enter(Some(Arc::default()));
            run(runtime, &["SELECT 1"]);
            assert_eq!(seen.take().0, ["7/a"]);
            run(
                runtime,
                &["WITHIN TENANT 'b' USER 'u' AS ROLE 'read' SELECT 2"],
            );
            assert_eq!(seen.take().0.last().unwrap(), "7/b");
            run(runtime, &["SELECT 3"]);
            assert_eq!(seen.take().0, ["7/a"]);
        });
    }

    #[test]
    fn another_login_or_connection_never_gets_the_span_of_the_last_one() {
        logged(|runtime, seen| {
            let (first, second) = (Arc::default(), Arc::default());
            let log_in = |tenant: &str| {
                let user = UserId::from_parts(Some(tenant), "u");
                context::set_current_auth_principal(user, Role::Read);
                context::set_current_tenant(tenant.to_string());
            };
            {
                let _log = ConnectionLog::enter(Some(Arc::clone(&first)));
                log_in("a");
                run(runtime, &["SELECT 1"]);
                log_in("b");
                run(runtime, &["SELECT 2"]);
                {
                    let _log = ConnectionLog::enter(Some(second));
                    context::set_current_connection_id(8);
                    run(runtime, &["SELECT 3"]);
                    context::set_current_connection_id(7);
                }
                run(runtime, &["SELECT 4"]);
            }
            let (entered, created) = seen.take();
            assert_eq!(entered, ["7/a", "7/b", "8/b", "7/b"]);
            assert_eq!(created, 3);
            // A pooled connection has another number for its next user.
            let _log = ConnectionLog::enter(Some(first));
            context::set_current_connection_id(9);
            run(runtime, &["SELECT 5"]);
            assert_eq!(seen.take().0, ["9/b"]);
        });
    }
}
