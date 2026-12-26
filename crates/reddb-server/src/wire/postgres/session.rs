use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::protocol::{PgWireError, TransactionStatus, PG_PROTOCOL_V3_2};
use crate::crypto::{const_time::constant_time_eq, os_random};
use crate::runtime::query_budget::RequestCancellation;
use crate::runtime::{execution_context, RedDBRuntime};
use crate::wire::read_ahead::SharedConnection;

#[derive(Default)]
pub(super) struct Sessions {
    next_id: u32,
    backends: HashMap<u32, Arc<Backend>>,
    looking: bool,
}

#[derive(Default)]
struct Backend {
    key: Vec<u8>,
    running: Mutex<Option<Running>>,
    connection: std::sync::OnceLock<Arc<dyn Connection>>,
    tenant: Option<String>,
    listening: Mutex<Listening>,
    signal: Arc<tokio::sync::Notify>,
}

struct Running {
    token: RequestCancellation,
    /// It ran already when the connections were looked at the last time.
    seen: bool,
}

/// The socket of a session, looked at while its statement runs.
pub(super) trait Connection: Send + Sync {
    fn is_closed(&self) -> bool;
}

/// How often the connections of running statements are looked at. A statement
/// blocks the task of its session, which can't notice the end by itself.
const LOOK_EVERY: std::time::Duration = std::time::Duration::from_millis(250);

#[derive(Default)]
struct Listening {
    channels: HashSet<String>,
    pending: VecDeque<Notification>,
}

#[derive(Clone)]
pub(super) struct Notification {
    pub pid: u32,
    pub channel: String,
    pub payload: String,
}

const MAX_CHANNELS: usize = 64;
const MAX_PENDING_NOTIFICATIONS: usize = 64;

pub(super) struct Session {
    sessions: Arc<Mutex<Sessions>>,
    backend: Arc<Backend>,
    runtime: Arc<RedDBRuntime>,
    pub failed: AtomicBool,
    connection_id: u64,
    pub pid: u32,
    initial_application_name: String,
    application_name: Mutex<String>,
    initial_read_only: bool,
    read_only: AtomicBool,
    pub temporary: std::sync::OnceLock<Mutex<crate::runtime::temporary_tables::TemporaryTables>>,
    pub cursors: Mutex<HashMap<String, super::sql_session::SqlCursor>>,
}

tokio::task_local! { pub(super) static SESSION: Session; }

impl<S: tokio::io::AsyncRead + Unpin + Send> Connection for SharedConnection<S> {
    fn is_closed(&self) -> bool {
        self.closed_now()
    }
}

impl Sessions {
    pub fn cancel(&self, pid: u32, key: &[u8]) {
        if let Some(backend) = self.backends.get(&pid) {
            if constant_time_eq(&backend.key, key) {
                if let Some(running) = &*backend.running.lock().expect("PG query state") {
                    running.token.cancel();
                }
            }
        }
    }

    /// Stops the statements whose client has closed the connection. Only those
    /// that ran at the last look too: most end long before that.
    fn stop_abandoned(&self) {
        for backend in self.backends.values() {
            let mut running = backend.running.lock().expect("PG query state");
            let Some(running) = running.as_mut() else {
                continue;
            };
            if !std::mem::replace(&mut running.seen, true) {
                continue;
            }
            if backend.connection.get().is_some_and(|c| c.is_closed()) {
                running.token.cancel();
            }
        }
    }

    /// One task for all sessions of a listener, as long as there are any.
    fn look_at_connections(&mut self, sessions: &Arc<Mutex<Sessions>>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if std::mem::replace(&mut self.looking, true) {
            return;
        }
        let sessions = Arc::downgrade(sessions);
        handle.spawn(async move {
            loop {
                tokio::time::sleep(LOOK_EVERY).await;
                let Some(sessions) = sessions.upgrade() else {
                    return;
                };
                let mut sessions = sessions.lock().expect("PG session registry");
                if sessions.backends.is_empty() {
                    sessions.looking = false;
                    return;
                }
                sessions.stop_abandoned();
            }
        });
    }
}

impl Session {
    pub fn register(
        sessions: Arc<Mutex<Sessions>>,
        version: u32,
        runtime: Arc<RedDBRuntime>,
        application_name: &str,
        tenant: Option<String>,
        default_transaction_read_only: bool,
    ) -> Result<Self, PgWireError> {
        // Runtime transaction IDs are process-wide. Backend PIDs are listener-local.
        static NEXT_PG_CONNECTION: AtomicU64 = AtomicU64::new(0x5047_0000_0000_0000);
        let mut key = vec![0; if version >= PG_PROTOCOL_V3_2 { 32 } else { 4 }];
        os_random::fill_bytes(&mut key).map_err(|e| PgWireError::Io(std::io::Error::other(e)))?;
        let backend = Arc::new(Backend {
            key,
            tenant,
            ..Backend::default()
        });
        let mut state = sessions.lock().expect("PG session registry");
        let pid = loop {
            state.next_id = (state.next_id % i32::MAX as u32) + 1;
            if !state.backends.contains_key(&state.next_id) {
                break state.next_id;
            }
        };
        state.backends.insert(pid, Arc::clone(&backend));
        state.look_at_connections(&sessions);
        drop(state);
        Ok(Self {
            sessions,
            backend,
            pid,
            runtime,
            failed: AtomicBool::new(false),
            connection_id: NEXT_PG_CONNECTION.fetch_add(1, Ordering::Relaxed),
            initial_application_name: application_name.to_owned(),
            application_name: Mutex::new(application_name.to_owned()),
            initial_read_only: default_transaction_read_only,
            read_only: AtomicBool::new(default_transaction_read_only),
            temporary: Default::default(),
            cursors: Mutex::default(),
        })
    }

    pub fn status(&self) -> TransactionStatus {
        if !self.runtime.connection_in_transaction(self.connection_id) {
            TransactionStatus::Idle
        } else if self.failed.load(Ordering::Relaxed) {
            TransactionStatus::Failed
        } else {
            TransactionStatus::InTransaction
        }
    }

    /// Engine transaction context is thread-local. Install it for one poll,
    /// restoring the worker's prior context even when the future yields or unwinds.
    pub fn enter(&self) -> ConnectionScope {
        let previous_conn = execution_context::current_connection_id();
        execution_context::set_current_connection_id(self.connection_id);
        let previous_read_only = execution_context::set_session_read_only(self.is_read_only());
        ConnectionScope(previous_conn, previous_read_only)
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Relaxed)
    }

    pub fn initial_read_only(&self) -> bool {
        self.initial_read_only
    }

    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.store(read_only, Ordering::Relaxed);
    }

    pub fn application_name(&self, change: Option<Option<&str>>) -> String {
        let mut name = self.application_name.lock().expect("PG session settings");
        if let Some(change) = change {
            *name = change.unwrap_or(&self.initial_application_name).to_owned();
        }
        name.clone()
    }

    pub fn listen(&self, channel: String) -> bool {
        let mut state = self
            .backend
            .listening
            .lock()
            .expect("PG notification state");
        if state.channels.len() >= MAX_CHANNELS && !state.channels.contains(&channel) {
            return false;
        }
        state.channels.insert(channel);
        true
    }

    pub fn unlisten(&self, channel: Option<&str>) {
        let mut state = self
            .backend
            .listening
            .lock()
            .expect("PG notification state");
        if let Some(channel) = channel {
            state.channels.remove(channel);
        } else {
            state.channels.clear();
        }
    }

    pub fn publish(&self, channel: &str, payload: &str) -> bool {
        // Serialize publishers across the preflight and enqueue steps so a
        // queue limit can reject a notification before anyone receives it.
        let sessions = self.sessions.lock().expect("PG session registry");
        let mut targets = Vec::new();
        for backend in sessions
            .backends
            .values()
            .filter(|b| b.tenant == self.backend.tenant)
        {
            let state = backend.listening.lock().expect("PG notification state");
            if state.channels.contains(channel) {
                if state.pending.len() >= MAX_PENDING_NOTIFICATIONS {
                    return false;
                }
                targets.push((backend, state));
            }
        }
        for (backend, mut state) in targets {
            state.pending.push_back(Notification {
                pid: self.pid,
                channel: channel.into(),
                payload: payload.into(),
            });
            backend.signal.notify_one();
        }
        true
    }

    pub fn take_notifications(&self) -> VecDeque<Notification> {
        std::mem::take(
            &mut self
                .backend
                .listening
                .lock()
                .expect("PG notification state")
                .pending,
        )
    }

    pub fn notification_signal(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.backend.signal)
    }

    pub fn set_connection(&self, connection: Arc<dyn Connection>) {
        let _ = self.backend.connection.set(connection);
    }

    pub fn key(&self) -> &[u8] {
        &self.backend.key
    }

    pub fn begin(&self) -> RunningQuery {
        let token = RequestCancellation::new();
        *self.backend.running.lock().expect("PG query state") = Some(Running {
            token: token.clone(),
            seen: false,
        });
        RunningQuery {
            backend: Arc::clone(&self.backend),
            token,
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.runtime.connection_in_transaction(self.connection_id) {
            let _scope = self.enter();
            if let Err(error) = self.runtime.rollback_connection(self.connection_id) {
                tracing::error!(%error, "could not roll back disconnected PG session");
            }
        }
        self.runtime.end_connection(self.connection_id);
        self.sessions
            .lock()
            .expect("PG session registry")
            .backends
            .remove(&self.pid);
    }
}

pub(super) struct ConnectionScope(u64, bool);

impl Drop for ConnectionScope {
    fn drop(&mut self) {
        execution_context::set_current_connection_id(self.0);
        execution_context::set_session_read_only(self.1);
    }
}

pub(super) struct RunningQuery {
    backend: Arc<Backend>,
    pub token: RequestCancellation,
}

impl Drop for RunningQuery {
    fn drop(&mut self) {
        self.backend.running.lock().expect("PG query state").take();
    }
}
