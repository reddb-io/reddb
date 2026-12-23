//! Backup Scheduler — automatic periodic snapshots with optional remote upload.
//!
//! Runs as a background thread. `runtime::backup_schedule` decides from the
//! environment and `red.config` whether it runs, and how often.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

/// Said when a backup succeeds without a remote store.
pub(crate) const NOT_UPLOADED: &str = "no remote store is configured, so no copy left this server";

/// After a start, the store is asked for its newest backup only after this
/// time, so that the start stays fast. An interval that is shorter wins.
const FIRST_LOOK: Duration = Duration::from_secs(60);

/// Result of a backup operation.
#[derive(Debug, Clone)]
pub struct BackupResult {
    /// Snapshot identifier
    pub snapshot_id: u64,
    /// Whether the snapshot was uploaded to remote backend
    pub uploaded: bool,
    /// Where the uploaded snapshot is: its full path in a file store, or the
    /// store's name and the object key
    pub uploaded_to: Option<String>,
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

/// What one scheduled backup did: the backup and, if older ones could not be
/// removed, why. Or why there is no backup.
pub(crate) type ScheduledBackup = Result<(BackupResult, Option<String>), String>;

struct Schedule {
    running: bool,
    /// The thread exists. It ends only while `running` is false.
    thread: bool,
    interval: Duration,
}

/// Backup scheduler that runs periodic snapshots in a background thread.
pub struct BackupScheduler {
    schedule: Arc<(Mutex<Schedule>, Condvar)>,
    last_backup: Arc<RwLock<Option<BackupResult>>>,
    total_backups: Arc<RwLock<u64>>,
    total_failures: Arc<RwLock<u64>>,
    history: Arc<RwLock<Vec<BackupResult>>>,
    max_history: usize,
    first_look: Duration,
}

impl BackupScheduler {
    /// Create a new scheduler (not yet started).
    pub fn new(interval_secs: u64) -> Self {
        Self {
            schedule: Arc::new((
                Mutex::new(Schedule {
                    running: false,
                    thread: false,
                    interval: Duration::from_secs(interval_secs.max(1)),
                }),
                Condvar::new(),
            )),
            last_backup: Arc::new(RwLock::new(None)),
            total_backups: Arc::new(RwLock::new(0)),
            total_failures: Arc::new(RwLock::new(0)),
            history: Arc::new(RwLock::new(Vec::new())),
            max_history: 50,
            first_look: FIRST_LOOK,
        }
    }

    fn schedule(&self) -> MutexGuard<'_, Schedule> {
        self.schedule.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Start the scheduler background thread, if it doesn't run.
    ///
    /// `newest_age` tells how old the newest backup in the store is, and `None`
    /// if there is none. The first backup is due one interval after that one,
    /// so restarts neither put backups off for ever nor add extra ones.
    /// `backup` makes one backup. `None` ends the thread: the server is gone.
    pub(crate) fn start<N, F>(&self, newest_age: N, backup: F)
    where
        N: Fn() -> Option<Duration> + Send + 'static,
        F: Fn() -> Option<ScheduledBackup> + Send + 'static,
    {
        {
            let mut schedule = self.schedule();
            schedule.running = true;
            if schedule.thread {
                self.schedule.1.notify_all();
                return;
            }
            schedule.thread = true;
        }

        let schedule = Arc::clone(&self.schedule);
        let last_backup = Arc::clone(&self.last_backup);
        let total_backups = Arc::clone(&self.total_backups);
        let total_failures = Arc::clone(&self.total_failures);
        let history = Arc::clone(&self.history);
        let max_history = self.max_history;
        let first_look = self.first_look;

        let started = std::thread::Builder::new()
            .name("reddb-backup-scheduler".into())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || {
                let mut since = Instant::now();
                // Age of the newest backup at `since`; `None` until the store was asked.
                let mut age = None;
                let mut reported = None;
                while wait_until_due(&schedule, since, age, first_look) {
                    if age.is_none() {
                        age = Some(newest_age().unwrap_or(Duration::MAX));
                        since = Instant::now();
                        continue;
                    }
                    let Some(result) = backup() else {
                        let mut state = schedule.0.lock().unwrap_or_else(|e| e.into_inner());
                        state.running = false;
                        state.thread = false;
                        return;
                    };
                    age = Some(Duration::ZERO);
                    since = Instant::now();
                    report(&result, &mut reported);
                    match result {
                        Ok((result, _)) => {
                            *last_backup.write().unwrap_or_else(|e| e.into_inner()) =
                                Some(result.clone());
                            *total_backups.write().unwrap_or_else(|e| e.into_inner()) += 1;
                            let mut hist = history.write().unwrap_or_else(|e| e.into_inner());
                            hist.push(result);
                            if hist.len() > max_history {
                                hist.remove(0);
                            }
                        }
                        Err(_) => {
                            *total_failures.write().unwrap_or_else(|e| e.into_inner()) += 1;
                        }
                    }
                }
            });
        if let Err(error) = started {
            tracing::error!(target: "reddb::backup", %error, "scheduled backups could not start");
            let mut schedule = self.schedule();
            schedule.running = false;
            schedule.thread = false;
        }
    }

    /// Stop the scheduler.
    pub fn stop(&self) {
        self.schedule().running = false;
        self.schedule.1.notify_all();
    }

    /// Update the backup interval. It counts from the last backup, not from now.
    pub fn set_interval(&self, secs: u64) {
        self.schedule().interval = Duration::from_secs(secs.max(1));
        self.schedule.1.notify_all();
    }

    /// Record a manual backup result.
    pub fn record_backup(&self, result: BackupResult) {
        *self.last_backup.write().unwrap_or_else(|e| e.into_inner()) = Some(result.clone());
        *self
            .total_backups
            .write()
            .unwrap_or_else(|e| e.into_inner()) += 1;
        let mut hist = self.history.write().unwrap_or_else(|e| e.into_inner());
        hist.push(result);
        if hist.len() > self.max_history {
            hist.remove(0);
        }
    }

    /// Get current status.
    pub fn status(&self) -> BackupStatus {
        let (running, interval_secs) = {
            let schedule = self.schedule();
            (schedule.running, schedule.interval.as_secs())
        };
        BackupStatus {
            running,
            interval_secs,
            last_backup: self
                .last_backup
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            total_backups: *self.total_backups.read().unwrap_or_else(|e| e.into_inner()),
            total_failures: *self
                .total_failures
                .read()
                .unwrap_or_else(|e| e.into_inner()),
            history: self
                .history
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        }
    }

    /// Check if scheduler is running.
    pub fn is_running(&self) -> bool {
        self.schedule().running
    }
}

impl Default for BackupScheduler {
    fn default() -> Self {
        Self::new(3600)
    }
}

impl Drop for BackupScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Sleep until the next step is due. False: the scheduler was stopped.
fn wait_until_due(
    schedule: &(Mutex<Schedule>, Condvar),
    since: Instant,
    age: Option<Duration>,
    first_look: Duration,
) -> bool {
    let mut state = schedule.0.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if !state.running {
            state.thread = false;
            return false;
        }
        let wait = match age {
            None => state.interval.min(first_look),
            Some(age) => state.interval.saturating_sub(age),
        };
        let left = wait.saturating_sub(since.elapsed());
        if left.is_zero() {
            return true;
        }
        state = schedule
            .1
            .wait_timeout(state, left)
            .unwrap_or_else(|e| e.into_inner())
            .0;
    }
}

/// Log what went wrong, but not the same problem after every interval.
fn report(result: &ScheduledBackup, reported: &mut Option<String>) {
    let problem = match result {
        Err(error) => Some(format!("a scheduled backup failed: {error}")),
        Ok((_, Some(problem))) => Some(problem.clone()),
        Ok((backup, None)) if !backup.uploaded => {
            Some(format!("a scheduled backup made no copy: {NOT_UPLOADED}"))
        }
        Ok(_) => None,
    };
    // Names of files and times differ each time, the problem doesn't.
    let same = problem
        .as_ref()
        .map(|text| text.replace(|c: char| c.is_ascii_digit(), ""));
    if same == *reported {
        return;
    }
    match &problem {
        Some(problem) => tracing::warn!(
            target: "reddb::backup",
            "{problem}. This is not logged again until it changes"
        ),
        None => tracing::info!(target: "reddb::backup", "scheduled backups work again"),
    }
    *reported = same;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const HOUR: Duration = Duration::from_secs(3600);

    fn done() -> ScheduledBackup {
        let result = BackupResult {
            snapshot_id: 1,
            uploaded: true,
            uploaded_to: None,
            duration_ms: 0,
            timestamp: 0,
        };
        Ok((result, None))
    }

    /// How many backups an hourly schedule makes shortly after a start.
    fn backups_after_start(newest_age: Option<Duration>) -> usize {
        let mut scheduler = BackupScheduler::new(HOUR.as_secs());
        scheduler.first_look = Duration::from_millis(10);
        let made = Arc::new(AtomicUsize::new(0));
        let (asked, looked) = std::sync::mpsc::channel();
        let count = Arc::clone(&made);
        scheduler.start(
            move || {
                let _ = asked.send(());
                newest_age
            },
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                Some(done())
            },
        );
        looked
            .recv_timeout(Duration::from_secs(30))
            .expect("the scheduler looks for the newest backup");
        std::thread::sleep(Duration::from_millis(300));
        made.load(Ordering::SeqCst)
    }

    #[test]
    fn the_first_backup_is_due_one_interval_after_the_newest_one() {
        assert_eq!(backups_after_start(None), 1, "there is no backup");
        assert_eq!(backups_after_start(Some(2 * HOUR)), 1, "the newest is old");
        assert_eq!(backups_after_start(Some(HOUR / 2)), 0, "it is new enough");
    }

    #[test]
    fn a_shorter_interval_and_a_stop_work_at_once() {
        let mut scheduler = BackupScheduler::new(HOUR.as_secs());
        scheduler.first_look = Duration::from_millis(10);
        let (made, backups) = std::sync::mpsc::channel();
        scheduler.start(
            || Some(Duration::ZERO),
            move || {
                let _ = made.send(());
                Some(done())
            },
        );
        assert!(backups.recv_timeout(Duration::from_millis(300)).is_err());
        scheduler.set_interval(1);
        backups
            .recv_timeout(Duration::from_secs(30))
            .expect("the new interval counts at once");
        scheduler.stop();
        assert!(!scheduler.is_running());
        // The thread gives its sender back when it ends.
        while backups.recv_timeout(Duration::from_secs(30)).is_ok() {}
        assert!(matches!(
            backups.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn the_same_problem_is_reported_once() {
        let mut reported = None;
        report(&Err("no space for 17.snapshot".into()), &mut reported);
        let first = reported.clone();
        assert!(first.is_some());
        report(&Err("no space for 18.snapshot".into()), &mut reported);
        assert_eq!(reported, first);
        report(&Err("access denied".into()), &mut reported);
        assert_ne!(reported, first);
        report(&done(), &mut reported);
        assert_eq!(reported, None);
    }
}
