use super::{RedDB, RedDBError, RedDBOptions, RedDBRuntime, UnifiedStore};
use reddb_types::Value;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

pub(super) fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) => Some(*n),
        _ => None,
    }
}

#[derive(Default, Debug)]
pub(super) struct Replies {
    pub attempted_rows: usize,
    pub acknowledged: usize,
    pub refused: usize,
    pub uncertain: usize,
    pub unanswered: usize,
    pub unexpected: usize,
    pub exhausted: bool,
}

impl Replies {
    pub fn send(&mut self, runtime: &RedDBRuntime, sql: &str, rows: usize) -> bool {
        // Charge the entire input before submission, including refusals and unwinds.
        self.attempted_rows += rows;
        let reply =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.execute_query(sql)));
        match reply {
            Ok(Ok(_)) => {
                self.acknowledged += 1;
                return true;
            }
            Ok(Err(RedDBError::ReadOnly(_))) => self.refused += 1,
            Ok(Err(error @ RedDBError::CommitUncertain { .. })) => {
                self.uncertain += 1;
                eprintln!("Uncertain write {sql}: {error}");
            }
            Ok(Err(error)) => {
                self.unexpected += 1;
                eprintln!("Unexpected reply to {sql}: {error}");
            }
            Err(_) => {
                self.unanswered += 1;
                eprintln!("No reply to {sql}");
            }
        }
        false
    }

    pub fn incomplete(&self) -> bool {
        self.exhausted || self.uncertain + self.unanswered + self.unexpected != 0
    }
}

// Record actual calls, not wakeups, SQL construction or time spent waiting for work.
pub(super) struct Insert {
    pub started: Instant,
    pub ended: Instant,
    pub rows: usize,
    pub acknowledged: bool,
}

impl Insert {
    pub fn submit(replies: &mut Replies, node: &RedDBRuntime, sql: &str, rows: usize) -> Self {
        let started = Instant::now();
        let acknowledged = replies.send(node, sql, rows);
        Self {
            started,
            ended: Instant::now(),
            rows,
            acknowledged,
        }
    }

    pub fn overlaps(&self, start: Instant, end: Instant) -> bool {
        self.started < end && self.ended > start
    }
}

// The embedded writer lives on RedDB, the pager on the store. Observe
// both without extending either lifetime across shutdown.
pub(super) struct Original {
    options: RedDBOptions,
    db: Weak<RedDB>,
    store: Weak<UnifiedStore>,
}

fn writer_locked(error: &RedDBError, path: &Path) -> bool {
    let message = match error {
        RedDBError::Internal(message)
        | RedDBError::Engine(message)
        | RedDBError::Catalog(message)
        | RedDBError::InvalidOperation(message) => message,
        _ => return false,
    };
    if message.rsplit(": ").next() == Some("Database is locked") {
        return true;
    }
    let writer = format!(
        "{} is already open for writing by another process",
        path.display()
    );
    let reason = message
        .strip_prefix("INVALID_OPERATION: ")
        .unwrap_or(message);
    reason == writer
        || reason
            == format!("{writer}; an embedded single-file store has exactly one writer process")
}

impl Original {
    pub fn capture(node: &RedDBRuntime) -> Self {
        let db = node.db();
        let mut options = db.options().clone().with_replica_loop_enabled(false);
        options.replication.role = node.replication_role();
        options.replication.term = node.current_replication_term();
        options.create_if_missing = false;
        options.force_create = false;
        Self {
            options,
            db: Arc::downgrade(&db),
            store: Arc::downgrade(&db.store()),
        }
    }

    pub fn report_owners(&self, name: &str) {
        println!(
            "RESULT before final drop {name} db={} store={}",
            self.db.strong_count(),
            self.store.strong_count()
        );
    }

    pub fn reopen(self, name: &str) -> Result<RedDBRuntime, String> {
        let started = Instant::now();
        let deadline = started + Duration::from_secs(10);
        let mut attempts = 0;
        let mut polls = 0;
        let mut waited = Duration::ZERO;
        let mut last_lock = None;
        let result = loop {
            if polls == 201 || Instant::now() >= deadline {
                break Err(format!(
                    "{name} writer release failed: db={} store={} last_lock={last_lock:?}",
                    self.db.strong_count(),
                    self.store.strong_count()
                ));
            }
            polls += 1;
            if self.db.strong_count() == 0 && self.store.strong_count() == 0 {
                let Some(path) = self.options.data_path.as_deref() else {
                    break Err(format!("{name} has no original file"));
                };
                if !path.is_file()
                    || self.options.remote_backend.is_some()
                    || self.options.remote_backend_atomic.is_some()
                {
                    break Err(format!(
                        "{name} requires an existing local file: {}",
                        path.display()
                    ));
                }
                attempts += 1;
                match RedDBRuntime::with_options(self.options.clone()) {
                    Ok(node) => break Ok(node),
                    Err(error) => {
                        if !writer_locked(&error, path) {
                            break Err(format!("{name} open failed: {error:?}"));
                        }
                        last_lock = Some(error.to_string());
                    }
                }
            }
            let sleep = Instant::now();
            std::thread::sleep(
                Duration::from_millis(50).min(deadline.saturating_duration_since(sleep)),
            );
            waited += sleep.elapsed();
        };
        println!("RESULT reopen {name} polls={polls} attempts={attempts} waited_us={} elapsed_us={} db={} store={} last_lock={last_lock:?} ok={}",
            waited.as_micros(), started.elapsed().as_micros(), self.db.strong_count(), self.store.strong_count(), result.is_ok());
        result
    }
}

pub(super) fn compare<T: Eq + std::fmt::Debug>(
    name: &str,
    expected: &[T],
    actual: &[T],
    faults: &mut Vec<String>,
) {
    if expected == actual {
        println!("RESULT exact {name}: {} entries", actual.len());
        return;
    }
    let at = expected
        .iter()
        .zip(actual)
        .position(|(x, y)| x != y)
        .unwrap_or(expected.len().min(actual.len()));
    let fault = format!(
        "{name} expected {} rows, got {}, first difference at {at}: {:?} vs {:?}",
        expected.len(),
        actual.len(),
        expected.get(at),
        actual.get(at)
    );
    eprintln!("{fault}");
    faults.push(fault);
}
