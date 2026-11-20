//! Automatic checkpoints for nodes without a remote backup backend.
//!
//! The backup tasks own the checkpoint cadence when a backend is configured.
//! Without one nothing else publishes the WAL into the paged store, so the
//! WAL and every resident overlay grow until an operator checkpoints by hand.
//! This task checkpoints when enough time passed or enough changes
//! accumulated, and never when nothing changed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::RedDBRuntime;

pub(super) const INTERVAL_VAR: &str = "REDDB_CHECKPOINT_INTERVAL_SECS";
pub(super) const MAX_CHANGES_VAR: &str = "REDDB_CHECKPOINT_MAX_CHANGES";
const DEFAULT_INTERVAL_SECS: u64 = 900;
const DEFAULT_MAX_CHANGES: u64 = 100_000;
/// A checkpoint fences publication, so even a write-heavy node gets a gap
/// between two of them. It also paces retries after a failed checkpoint.
const MIN_SPACING: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AutoCheckpointConfig {
    /// Checkpoint once this long passed since the last attempt. `None` = off.
    interval: Option<Duration>,
    /// Checkpoint once this many changes accumulated. `None` = off.
    max_changes: Option<u64>,
}

impl AutoCheckpointConfig {
    /// Unset selects the default; `0` turns that trigger off.
    pub(super) fn from_env(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let parse = |name: &str, default: u64| -> Result<Option<u64>, String> {
            let Some(raw) = lookup(name) else {
                return Ok(Some(default));
            };
            let value: u64 = raw
                .trim()
                .parse()
                .map_err(|_| format!("{name} must be a non-negative integer, got '{raw}'"))?;
            Ok((value > 0).then_some(value))
        };
        Ok(Self {
            interval: parse(INTERVAL_VAR, DEFAULT_INTERVAL_SECS)?.map(Duration::from_secs),
            max_changes: parse(MAX_CHANGES_VAR, DEFAULT_MAX_CHANGES)?,
        })
    }

    fn enabled(&self) -> bool {
        self.interval.is_some() || self.max_changes.is_some()
    }

    fn due(&self, since_last: Duration, changes: u64) -> bool {
        changes > 0
            && since_last >= MIN_SPACING
            && (self.interval.is_some_and(|interval| since_last >= interval)
                || self.max_changes.is_some_and(|max| changes >= max))
    }
}

/// Stops the task when dropped; the server keeps it for its lifetime.
pub(super) struct AutoCheckpointHandle {
    stop: Arc<AtomicBool>,
    _thread: Option<thread::JoinHandle<()>>,
}

impl Drop for AutoCheckpointHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

pub(super) fn spawn(
    runtime: &RedDBRuntime,
    config: AutoCheckpointConfig,
) -> Option<AutoCheckpointHandle> {
    if !config.enabled() {
        tracing::info!("automatic checkpoints disabled by configuration");
        return None;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let thread = {
        let stop = Arc::clone(&stop);
        let runtime = runtime.clone();
        thread::Builder::new()
            .name("red-auto-checkpoint".into())
            .spawn(move || run(&runtime, config, &stop))
            .ok()
    };
    tracing::info!(
        interval_secs = config.interval.map(|interval| interval.as_secs()),
        max_changes = config.max_changes,
        "automatic checkpoints enabled"
    );
    Some(AutoCheckpointHandle {
        stop,
        _thread: thread,
    })
}

fn run(runtime: &RedDBRuntime, config: AutoCheckpointConfig, stop: &AtomicBool) {
    let mut last_attempt = Instant::now();
    let mut checkpointed_lsn = runtime.replication_commit_lsn();
    while !stop.load(Ordering::Acquire) {
        // Short wake so shutdown stays responsive under a long interval.
        thread::sleep(Duration::from_secs(1));
        let lsn = runtime.replication_commit_lsn();
        let changes = lsn.saturating_sub(checkpointed_lsn);
        if !config.due(last_attempt.elapsed(), changes) {
            continue;
        }
        let started = Instant::now();
        match runtime.checkpoint() {
            Ok(()) => {
                checkpointed_lsn = lsn;
                tracing::info!(
                    changes,
                    duration_ms = started.elapsed().as_millis() as u64,
                    "automatic checkpoint completed"
                );
            }
            // Keep the changes pending: the next attempt is paced by
            // `MIN_SPACING` and the configured interval.
            Err(error) => tracing::warn!(%error, changes, "automatic checkpoint failed"),
        }
        last_attempt = Instant::now();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(pairs: &[(&str, &str)]) -> Result<AutoCheckpointConfig, String> {
        AutoCheckpointConfig::from_env(|name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string())
        })
    }

    #[test]
    fn defaults_checkpoint_by_time_and_by_changes() {
        let config = config(&[]).expect("defaults");
        assert!(config.enabled());
        let interval = Duration::from_secs(DEFAULT_INTERVAL_SECS);
        // Nothing changed: never due, however long it has been.
        assert!(!config.due(interval * 10, 0));
        // One change is published once the interval passes.
        assert!(!config.due(interval - Duration::from_secs(1), 1));
        assert!(config.due(interval, 1));
        // A burst is published early, but not back to back.
        assert!(config.due(MIN_SPACING, DEFAULT_MAX_CHANGES));
        assert!(!config.due(MIN_SPACING - Duration::from_secs(1), u64::MAX));
    }

    #[test]
    fn zero_turns_a_trigger_off_and_garbage_is_rejected() {
        let by_changes = config(&[(INTERVAL_VAR, "0"), (MAX_CHANGES_VAR, "10")]).expect("config");
        assert!(by_changes.enabled());
        assert!(!by_changes.due(Duration::from_secs(86_400), 9));
        assert!(by_changes.due(MIN_SPACING, 10));

        let by_time = config(&[(INTERVAL_VAR, "60"), (MAX_CHANGES_VAR, "0")]).expect("config");
        assert!(!by_time.due(Duration::from_secs(59), u64::MAX));
        assert!(by_time.due(Duration::from_secs(60), 1));

        let off = config(&[(INTERVAL_VAR, "0"), (MAX_CHANGES_VAR, "0")]).expect("config");
        assert!(!off.enabled());
        assert!(!off.due(Duration::from_secs(86_400), u64::MAX));

        let error = config(&[(INTERVAL_VAR, "soon")]).expect_err("invalid interval");
        assert!(error.contains(INTERVAL_VAR), "{error}");
        assert!(config(&[(MAX_CHANGES_VAR, "-1")]).is_err());
    }
}
