use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::protocol::{PgWireError, PG_PROTOCOL_V3_2};
use crate::crypto::{const_time::constant_time_eq, os_random};
use crate::runtime::query_budget::RequestCancellation;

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
    pub fn register(sessions: Arc<Mutex<Sessions>>, version: u32) -> Result<Self, PgWireError> {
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
        })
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
        self.sessions
            .lock()
            .expect("PG session registry")
            .backends
            .remove(&self.pid);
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
