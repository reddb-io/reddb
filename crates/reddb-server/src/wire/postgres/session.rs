use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::protocol::{PgWireError, TransactionStatus, PG_PROTOCOL_V3_2};
use crate::crypto::{const_time::constant_time_eq, os_random};
use crate::runtime::query_budget::RequestCancellation;
use crate::runtime::{execution_context, RedDBRuntime};

#[derive(Default)]
pub(super) struct Sessions {
    next_id: u32,
    backends: HashMap<u32, Arc<Backend>>,
}

#[derive(Default)]
struct Backend {
    key: Vec<u8>,
    running: Mutex<Option<RequestCancellation>>,
}

pub(super) struct Session {
    sessions: Arc<Mutex<Sessions>>,
    backend: Arc<Backend>,
    runtime: Arc<RedDBRuntime>,
    pub failed: AtomicBool,
    connection_id: u64,
    pub pid: u32,
}

tokio::task_local! { pub(super) static SESSION: Session; }

impl Sessions {
    pub fn cancel(&self, pid: u32, key: &[u8]) {
        if let Some(backend) = self.backends.get(&pid) {
            if constant_time_eq(&backend.key, key) {
                if let Some(request) = &*backend.running.lock().expect("PG query state") {
                    request.cancel();
                }
            }
        }
    }
}

impl Session {
    pub fn register(
        sessions: Arc<Mutex<Sessions>>,
        version: u32,
        runtime: Arc<RedDBRuntime>,
    ) -> Result<Self, PgWireError> {
        // Runtime transaction IDs are process-wide. Backend PIDs are listener-local.
        static NEXT_PG_CONNECTION: AtomicU64 = AtomicU64::new(0x5047_0000_0000_0000);
        let mut key = vec![0; if version >= PG_PROTOCOL_V3_2 { 32 } else { 4 }];
        os_random::fill_bytes(&mut key).map_err(|e| PgWireError::Io(std::io::Error::other(e)))?;
        let backend = Arc::new(Backend {
            key,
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
        let previous = execution_context::current_connection_id();
        execution_context::set_current_connection_id(self.connection_id);
        ConnectionScope(previous)
    }

    pub fn key(&self) -> &[u8] {
        &self.backend.key
    }

    pub fn begin(&self) -> RunningQuery {
        let token = RequestCancellation::new();
        *self.backend.running.lock().expect("PG query state") = Some(token.clone());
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
        self.sessions
            .lock()
            .expect("PG session registry")
            .backends
            .remove(&self.pid);
    }
}

pub(super) struct ConnectionScope(u64);

impl Drop for ConnectionScope {
    fn drop(&mut self) {
        execution_context::set_current_connection_id(self.0);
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
