use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::protocol::{PgWireError, TransactionStatus, PG_PROTOCOL_V3_2};
use crate::crypto::{const_time::constant_time_eq, os_random};
use crate::runtime::query_budget::RequestCancellation;
use crate::runtime::{execution_context, RedDBRuntime};
use crate::telemetry::span::{ConnectionLog, ConnectionLogGuard};

#[derive(Default)]
pub(super) struct Sessions {
    next_id: u32,
    backends: HashMap<u32, Arc<Backend>>,
}

/// Low 32 bits of `Backend::running_state` hold the active `RunningQuery` nesting depth.
const DEPTH_MASK: u64 = 0xFFFF_FFFF;
/// Bit 32 of `Backend::running_state` is held by `Sessions::cancel` while flagging `cancel`.
const CANCEL_IN_PROGRESS: u64 = 1u64 << 32;

#[derive(Default)]
struct Backend {
    key: Vec<u8>,
    cancel: RequestCancellation,
    running_state: AtomicU64,
    tenant: Option<String>,
    listening: Mutex<Listening>,
    has_notifications: AtomicBool,
    signal: Arc<tokio::sync::Notify>,
}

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
    pub has_cursors: AtomicBool,
    pub cursors: Mutex<HashMap<String, super::sql_session::SqlCursor>>,
    log: Arc<ConnectionLog>,
}

tokio::task_local! { pub(super) static SESSION: Session; }

impl Sessions {
    pub fn cancel(&self, pid: u32, key: &[u8]) {
        let Some(backend) = self.backends.get(&pid) else {
            return;
        };
        if !constant_time_eq(&backend.key, key) {
            return;
        }
        // Acquire CANCEL_IN_PROGRESS only while `active_depth > 0` so a cancel
        // observed during Query N can never race past Query N's finish and cancel Query N+1.
        let mut state = backend.running_state.load(Ordering::Acquire);
        loop {
            if (state & DEPTH_MASK) == 0 {
                return;
            }
            if (state & CANCEL_IN_PROGRESS) != 0 {
                std::hint::spin_loop();
                state = backend.running_state.load(Ordering::Acquire);
                continue;
            }
            match backend.running_state.compare_exchange_weak(
                state,
                state | CANCEL_IN_PROGRESS,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => state = actual,
            }
        }
        backend.cancel.cancel();
        backend
            .running_state
            .fetch_and(!CANCEL_IN_PROGRESS, Ordering::Release);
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
            has_cursors: AtomicBool::new(false),
            cursors: Mutex::default(),
            log: Arc::default(),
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
    pub fn enter(&self) -> ConnectionScope {
        let previous_conn = execution_context::current_connection_id();
        execution_context::set_current_connection_id(self.connection_id);
        let previous_read_only = execution_context::set_session_read_only(self.is_read_only());
        ConnectionScope {
            previous_conn,
            previous_read_only,
        }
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
            backend.has_notifications.store(true, Ordering::Release);
            backend.signal.notify_one();
        }
        true
    }
    pub fn take_notifications(&self) -> VecDeque<Notification> {
        if !self.backend.has_notifications.load(Ordering::Acquire) {
            return VecDeque::new();
        }
        let mut state = self
            .backend
            .listening
            .lock()
            .expect("PG notification state");
        self.backend
            .has_notifications
            .store(false, Ordering::Release);
        std::mem::take(&mut state.pending)
    }
    pub fn notification_signal(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.backend.signal)
    }
    pub fn key(&self) -> &[u8] {
        &self.backend.key
    }
    pub fn enter_log(&self) -> ConnectionLogGuard {
        ConnectionLog::enter(Some(Arc::clone(&self.log)))
    }
    pub fn begin(&self) -> RunningQuery {
        let mut state = self.backend.running_state.load(Ordering::Acquire);
        if (state & DEPTH_MASK) == 0 {
            while (state & CANCEL_IN_PROGRESS) != 0 {
                std::hint::spin_loop();
                state = self.backend.running_state.load(Ordering::Acquire);
            }
            self.backend.cancel.reset();
        }
        let prev = self.backend.running_state.fetch_add(1, Ordering::Release);
        assert!(
            (prev & DEPTH_MASK) < DEPTH_MASK,
            "invariant: PGWire RunningQuery nesting depth must not overflow u32"
        );
        RunningQuery {
            backend: Arc::clone(&self.backend),
            token: self.backend.cancel.clone(),
            _log: ConnectionLog::enter(Some(Arc::clone(&self.log))),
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

pub(super) struct ConnectionScope {
    previous_conn: u64,
    previous_read_only: bool,
}

impl Drop for ConnectionScope {
    fn drop(&mut self) {
        execution_context::set_current_connection_id(self.previous_conn);
        execution_context::set_session_read_only(self.previous_read_only);
    }
}

pub(super) struct RunningQuery {
    backend: Arc<Backend>,
    pub token: RequestCancellation,
    _log: ConnectionLogGuard,
}

impl Drop for RunningQuery {
    fn drop(&mut self) {
        let prev = self.backend.running_state.fetch_sub(1, Ordering::Release);
        assert!(
            (prev & DEPTH_MASK) > 0,
            "invariant: RunningQuery drop must match an active begin()"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_in_progress_never_leaks_into_next_query() {
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let rt = Arc::new(RedDBRuntime::mem());
        let session =
            Session::register(Arc::clone(&sessions), 196608, rt, "test", None, false).unwrap();
        let pid = session.pid;
        let key = session.key().to_vec();

        // Cancel while idle must be a no-op.
        sessions.lock().unwrap().cancel(pid, &key);
        assert!(!session.backend.cancel.is_cancelled());

        // Cancel while Q1 is active flags Q1, then Q2 starts clean.
        let q1 = session.begin();
        assert!(!q1.token.is_cancelled());
        sessions.lock().unwrap().cancel(pid, &key);
        assert!(q1.token.is_cancelled());
        drop(q1);

        let q2 = session.begin();
        assert!(!q2.token.is_cancelled());
        // Nested begin preserves active state without resetting an in-flight cancel.
        sessions.lock().unwrap().cancel(pid, &key);
        let q2_nested = session.begin();
        assert!(q2_nested.token.is_cancelled());
        drop(q2_nested);
        drop(q2);

        // Simulate a CancelRequest stalled in flight after Q1 finishes:
        // Q2's begin() must wait for CANCEL_IN_PROGRESS to clear and reset the token.
        session
            .backend
            .running_state
            .store(CANCEL_IN_PROGRESS, Ordering::Release);
        let backend_bg = Arc::clone(&session.backend);
        let t = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(5));
            backend_bg.cancel.cancel();
            backend_bg
                .running_state
                .fetch_and(!CANCEL_IN_PROGRESS, Ordering::Release);
        });
        let q3 = session.begin();
        t.join().unwrap();
        assert!(
            !q3.token.is_cancelled(),
            "stale cancel from Q1 must never cancel Q3"
        );
        drop(q3);
    }
}
