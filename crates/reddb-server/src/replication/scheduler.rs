//! Backup Scheduler — automatic periodic snapshots with optional remote upload.
//!
//! Runs as a background thread, configurable via `red.config`:
//! - `backup.enabled` — enable/disable
//! - `backup.interval_secs` — backup interval (default 3600 = 1 hour)
//! - `backup.retention_count` — snapshots to keep

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// Result of a backup operation.
#[derive(Debug, Clone)]
pub struct BackupResult {
    /// Snapshot identifier
    pub snapshot_id: u64,
    /// Whether the snapshot was uploaded to remote backend
    pub uploaded: bool,
    /// Duration of the backup in milliseconds
    pub duration_ms: u64,
    /// When the backup was taken (unix ms)
    pub timestamp: u64,
}

/// Backup history and status.
#[derive(Debug, Clone)]
pub struct BackupStatus {
    /// Whether the scheduler is running
    pub running: bool,
    /// Interval in seconds between backups
    pub interval_secs: u64,
    /// Last backup result
    pub last_backup: Option<BackupResult>,
    /// Total backups completed since start
    pub total_backups: u64,
    /// Total backup failures since start
    pub total_failures: u64,
    /// Recent backup history
    pub history: Vec<BackupResult>,
}

struct SchedulerState {
    interval_secs: u64,
    last_backup: Option<BackupResult>,
    total_backups: u64,
    total_failures: u64,
    history: Vec<BackupResult>,
}

impl SchedulerState {
    fn record_success(&mut self, result: BackupResult, max_history: usize) {
        self.last_backup = Some(result.clone());
        self.total_backups += 1;
        self.history.push(result);
        if self.history.len() > max_history {
            self.history.remove(0);
        }
    }
}

/// Backup scheduler that runs periodic snapshots in a background thread.
pub struct BackupScheduler {
    running: Arc<AtomicBool>,
    state: Arc<RwLock<SchedulerState>>,
    max_history: usize,
}

impl BackupScheduler {
    /// Create a new scheduler (not yet started).
    pub fn new(interval_secs: u64) -> Self {
        Self {
            running: Arc::new(AtomicBool::new(false)),
            state: Arc::new(RwLock::new(SchedulerState {
                interval_secs,
                last_backup: None,
                total_backups: 0,
                total_failures: 0,
                history: Vec::new(),
            })),
            max_history: 50,
        }
    }

    /// Start the scheduler background thread.
    /// The `backup_fn` is called each interval to perform the actual backup.
    pub fn start<F>(&self, backup_fn: F)
    where
        F: Fn() -> Result<BackupResult, String> + Send + 'static,
    {
        if self.running.load(Ordering::SeqCst) {
            return;
        }
        self.running.store(true, Ordering::SeqCst);

        let running = Arc::clone(&self.running);
        let state = Arc::clone(&self.state);
        let max_history = self.max_history;

        std::thread::Builder::new()
            .name("reddb-backup-scheduler".into())
            .spawn(move || {
                while running.load(Ordering::SeqCst) {
                    let secs = state
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .interval_secs;
                    std::thread::sleep(Duration::from_secs(secs));
                    if !running.load(Ordering::SeqCst) {
                        break;
                    }
                    let outcome = backup_fn();
                    let mut st = state.write().unwrap_or_else(|e| e.into_inner());
                    match outcome {
                        Ok(result) => st.record_success(result, max_history),
                        Err(_) => st.total_failures += 1,
                    }
                }
            })
            .ok();
    }

    /// Stop the scheduler.
    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }

    /// Update the backup interval.
    pub fn set_interval(&self, secs: u64) {
        self.state
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .interval_secs = secs;
    }

    /// Record a manual backup result.
    pub fn record_backup(&self, result: BackupResult) {
        self.state
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .record_success(result, self.max_history);
    }

    /// Get current status.
    pub fn status(&self) -> BackupStatus {
        let st = self.state.read().unwrap_or_else(|e| e.into_inner());
        BackupStatus {
            running: self.running.load(Ordering::SeqCst),
            interval_secs: st.interval_secs,
            last_backup: st.last_backup.clone(),
            total_backups: st.total_backups,
            total_failures: st.total_failures,
            history: st.history.clone(),
        }
    }

    /// Check if scheduler is running.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

impl Default for BackupScheduler {
    fn default() -> Self {
        Self::new(3600)
    }
}
