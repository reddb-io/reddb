use super::{RedDBError, RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::time::{Duration, Instant};

pub(super) fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) => Some(*n),
        _ => None,
    }
}

#[derive(Default, Debug)]
pub(super) struct Replies {
    pub acknowledged: usize,
    pub refused: usize,
    pub uncertain: usize,
    pub unanswered: usize,
    pub unexpected: usize,
    pub exhausted: bool,
}

impl Replies {
    pub fn send(&mut self, runtime: &RedDBRuntime, sql: &str) -> bool {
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

pub(super) fn restart_options(node: &RedDBRuntime) -> RedDBOptions {
    let mut options = node.db().options().clone().with_replica_loop_enabled(false);
    options.replication.role = node.replication_role();
    options.replication.term = node.current_replication_term();
    options.create_if_missing = false;
    options.force_create = false;
    options
}

pub(super) fn reopen(options: RedDBOptions) -> RedDBRuntime {
    let deadline = Instant::now() + Duration::from_secs(10);
    for _ in 0..=200 {
        match RedDBRuntime::with_options(options.clone()) {
            Err(error)
                if error.to_string().contains("Database is locked")
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(50))
            }
            result => {
                return result.expect("reopen original data file without pulling from a peer")
            }
        }
    }
    panic!("original data file stayed locked");
}

pub(super) fn compare<T: Eq + std::fmt::Debug>(
    name: &str,
    expected: &[T],
    actual: &[T],
    faults: &mut Vec<String>,
) {
    if expected == actual {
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
