//! A checkpoint that finds a reader holding a collection defers it instead of
//! copying it with every writer waiting.
//!
//! On RedDB Cloud a 3.6-second scan of a 308,000-row table overlapped the
//! periodic checkpoint: the delta waited for it, gave up, and the checkpoint
//! copied the whole table and rebuilt its indexes, holding writers for 75
//! seconds. The table here is under the size the checkpoint waits for scans
//! of before it holds writers, which stands for a scan that begins after that
//! wait, as that one did.
use crate::storage::unified::store::{
    set_reader_deferral_wal_bytes_max_for_test, take_deferred_collections,
    take_republished_collections,
};
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const ROWS: u64 = 30_000;
/// Rows whose score the statements before the checkpoint change.
const UPDATED: u64 = 200;
/// How long the scan of the incident held the table.
const SCAN: Duration = Duration::from_millis(3_600);

fn open(path: &Path) -> RedDBRuntime {
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("open runtime");
    runtime.stop_background_tasks_for_test();
    runtime
}

fn load(runtime: &RedDBRuntime, table: &str, from: u64, to: u64) {
    for start in (from..to).step_by(512) {
        let values = (start..(start + 512).min(to))
            .map(|id| format!("({id}, {}, 'payload-{id}')", id % 7))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO {table} (id, score, payload) VALUES {values}"
            ))
            .expect("load rows");
    }
}

/// A table of `ROWS` rows published by a checkpoint, then changed by a
/// statement, so that the next checkpoint has a delta to write.
fn prepare(runtime: &RedDBRuntime) {
    for table in ["ratings", "side"] {
        runtime
            .execute_query(&format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)"
            ))
            .expect("create table");
    }
    load(runtime, "ratings", 0, ROWS);
    runtime.checkpoint().expect("baseline checkpoint");
    runtime
        .execute_query(&format!(
            "UPDATE ratings SET score = score + 100 WHERE id < {UPDATED}"
        ))
        .expect("change rows");
    take_republished_collections();
    take_deferred_collections();
}

fn scalar(runtime: &RedDBRuntime, sql: &str) -> u64 {
    let result = runtime.execute_query(sql).expect("scalar query");
    let record = &result.result.records[0];
    let value = record.get("n").expect("column n").display_string();
    value
        .parse::<f64>()
        .unwrap_or_else(|_| panic!("{sql} returned {value}")) as u64
}

/// The rows and the sum of the scores of `ratings`.
fn state(runtime: &RedDBRuntime) -> (u64, u64) {
    (
        scalar(runtime, "SELECT COUNT(*) AS n FROM ratings"),
        scalar(runtime, "SELECT SUM(score) AS n FROM ratings"),
    )
}

/// The state `prepare` leaves, with `inserted` rows of score 1 added after it.
fn expected(inserted: u64) -> (u64, u64) {
    let loaded: u64 = (0..ROWS).map(|id| id % 7).sum();
    (ROWS + inserted, loaded + 100 * UPDATED + inserted)
}

/// A scan of `ratings` in progress: it holds the table's base until released,
/// or until `hold` has passed.
struct HeldScan {
    release: mpsc::Sender<()>,
    thread: std::thread::JoinHandle<()>,
}

impl HeldScan {
    fn start(runtime: &RedDBRuntime, hold: Option<Duration>) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection("ratings")
            .expect("ratings");
        assert!(manager.has_backing(), "the table must be read from disk");
        let mut resident = std::collections::HashSet::new();
        manager.for_each_entity(|entity| {
            resident.insert(entity.id);
            true
        });
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    // A resident row is visited under its segment's read
                    // lock, which every insert into the table waits for: a
                    // scan stopped on one is a lock cycle with the writers
                    // of this test, not the reader of the incident. A scan
                    // stays on such a row for a moment only; it is the base
                    // it holds for as long as it runs. Stop on a base row.
                    if resident.contains(&entity.id) {
                        return true;
                    }
                    let _ = entered.send(());
                    match hold {
                        Some(hold) => {
                            let _ = release_rx.recv_timeout(hold);
                        }
                        None => {
                            let _ = release_rx.recv();
                        }
                    }
                    false
                })
                .expect("scan");
        });
        entered_rx.recv().expect("the scan began");
        Self { release, thread }
    }

    fn release(self) {
        drop(self.release);
        self.thread.join().expect("scan thread");
    }
}

/// Statements that insert one row at a time into `ratings` and `side` and
/// record the longest any of them waited.
struct Writers {
    stop: Arc<AtomicBool>,
    inserted: Arc<AtomicU64>,
    thread: std::thread::JoinHandle<Duration>,
}

impl Writers {
    fn start(runtime: &RedDBRuntime, first_id: u64) -> Self {
        let runtime = runtime.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let inserted = Arc::new(AtomicU64::new(0));
        let thread = {
            let stop = Arc::clone(&stop);
            let inserted = Arc::clone(&inserted);
            std::thread::spawn(move || {
                let mut longest = Duration::ZERO;
                let mut id = first_id;
                while !stop.load(Ordering::Acquire) {
                    for table in ["ratings", "side"] {
                        let started = Instant::now();
                        runtime
                            .execute_query(&format!(
                                "INSERT INTO {table} (id, score, payload) VALUES ({id}, 1, 'w')"
                            ))
                            .expect("concurrent insert");
                        longest = longest.max(started.elapsed());
                    }
                    inserted.fetch_add(1, Ordering::AcqRel);
                    id += 1;
                    std::thread::sleep(Duration::from_millis(2));
                }
                longest
            })
        };
        // Let them reach their steady pace before the checkpoint.
        while inserted.load(Ordering::Acquire) < 5 {
            std::thread::sleep(Duration::from_millis(5));
        }
        Self {
            stop,
            inserted,
            thread,
        }
    }

    /// Rows inserted into `ratings`, and the longest wait of a statement.
    fn stop(self) -> (u64, Duration) {
        self.stop.store(true, Ordering::Release);
        let longest = self.thread.join().expect("writer thread");
        (self.inserted.load(Ordering::Acquire), longest)
    }
}

/// Fails a test that has not finished within `limit`: names the step it was
/// at and the state of every thread of the process, and aborts it, instead of
/// leaving a deadlock to hang the run.
struct Deadline {
    step: Arc<std::sync::Mutex<String>>,
    done: Arc<AtomicBool>,
}

impl Deadline {
    fn new(test: &'static str, limit: Duration) -> Self {
        #[cfg(target_os = "linux")]
        // SAFETY: lets a debugger attach to this process to dump its stacks;
        // no memory is touched.
        unsafe {
            libc::prctl(libc::PR_SET_PTRACER, libc::PR_SET_PTRACER_ANY, 0, 0, 0);
        }
        let step = Arc::new(std::sync::Mutex::new(String::from("start")));
        let done = Arc::new(AtomicBool::new(false));
        {
            let step = Arc::clone(&step);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                let started = Instant::now();
                while started.elapsed() < limit {
                    if done.load(Ordering::Acquire) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                let step = step.lock().map(|step| step.clone()).unwrap_or_default();
                eprintln!("{test}: still at `{step}` after {limit:?}; threads:");
                eprintln!("{}", thread_states());
                eprintln!("{}", thread_stacks());
                std::process::abort();
            });
        }
        Self { step, done }
    }

    fn step(&self, step: impl Into<String>) {
        let step = step.into();
        eprintln!("step: {step}");
        if let Ok(mut current) = self.step.lock() {
            *current = step;
        }
    }
}

impl Drop for Deadline {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Release);
    }
}

/// Every thread's stack, which names the lock each one waits for, from gdb
/// when the machine has it.
fn thread_stacks() -> String {
    match std::process::Command::new("timeout")
        .args([
            "60",
            "gdb",
            "-p",
            &std::process::id().to_string(),
            "-batch",
            "-nx",
        ])
        .args(["-ex", "thread apply all bt 40"])
        .output()
    {
        Ok(output) => format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
        Err(error) => format!("(no gdb: {error})"),
    }
}

/// Name, scheduler state and kernel wait channel of every thread.
fn thread_states() -> String {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return "(no /proc)".into();
    };
    let mut lines = Vec::new();
    for task in tasks.flatten() {
        let path = task.path();
        let read = |name: &str| {
            std::fs::read_to_string(path.join(name))
                .unwrap_or_default()
                .trim()
                .to_owned()
        };
        let state = read("status")
            .lines()
            .find(|line| line.starts_with("State:"))
            .unwrap_or_default()
            .to_owned();
        lines.push(format!(
            "  {} {:?} {state} wchan={}",
            task.file_name().to_string_lossy(),
            read("comm"),
            read("wchan")
        ));
    }
    lines.join("\n")
}

fn of_ratings(log: Vec<String>) -> Vec<String> {
    log.into_iter()
        .filter(|entry| entry.starts_with("ratings:"))
        .collect()
}

/// A checkpoint the writers wait on for as long as a scan of a table runs,
/// and longer, is what took the control database down. This one must leave
/// the table and keep its delta for the next.
#[test]
fn a_checkpoint_defers_a_table_a_scan_holds_and_writers_do_not_wait_for_it() {
    let deadline = Deadline::new(
        "a_checkpoint_defers_a_table_a_scan_holds_and_writers_do_not_wait_for_it",
        Duration::from_secs(240),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("deferred.rdb");
    let runtime = open(&path);
    prepare(&runtime);

    deadline.step("hold a scan");
    let scan = HeldScan::start(&runtime, Some(SCAN));
    deadline.step("start writers");
    let writers = Writers::start(&runtime, ROWS);
    let started = Instant::now();
    deadline.step("deferring checkpoint");
    runtime.scheduled_checkpoint().expect("checkpoint");
    deadline.step("stop writers");
    let checkpoint = started.elapsed();
    std::thread::sleep(Duration::from_millis(100));
    let (inserted_during, longest_wait) = writers.stop();
    eprintln!(
        "checkpoint with a scan held: {checkpoint:?}, longest statement wait {longest_wait:?}"
    );
    let republished = of_ratings(take_republished_collections());
    let deferred = of_ratings(take_deferred_collections());
    assert!(
        republished.is_empty(),
        "the checkpoint copied the table: {republished:?}"
    );
    assert_eq!(
        deferred.len(),
        1,
        "the checkpoint did not defer: {deferred:?}"
    );
    assert!(
        checkpoint < Duration::from_millis(1_500),
        "the checkpoint took {checkpoint:?} with the scan held"
    );
    assert!(
        longest_wait < Duration::from_millis(1_500),
        "a statement waited {longest_wait:?} on the checkpoint"
    );
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(stats.deferrals_total, 1);
    assert_eq!(stats.deferred_collections, 1);
    assert!(stats.retained_wal_bytes > 0, "{stats:?}");
    assert_eq!(state(&runtime), expected(inserted_during));

    // The scan ends; the next checkpoint writes the delta it kept, the
    // statements before and during the first checkpoint included.
    deadline.step("release the scan");
    scan.release();
    runtime
        .execute_query(&format!(
            "INSERT INTO ratings (id, score, payload) VALUES ({}, 1, 'after')",
            ROWS + inserted_during
        ))
        .expect("insert after");
    let inserted = inserted_during + 1;
    deadline.step("next checkpoint");
    runtime.scheduled_checkpoint().expect("next checkpoint");
    assert!(of_ratings(take_republished_collections()).is_empty());
    assert!(of_ratings(take_deferred_collections()).is_empty());
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(stats.deferred_collections, 0);
    assert_eq!(
        stats.retained_wal_bytes, 0,
        "the WAL was not cut: {stats:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));
    drop(runtime);

    deadline.step("reopen");
    let reopened = open(&path);
    assert_eq!(state(&reopened), expected(inserted));
}

/// A store that stops between a checkpoint that deferred a table and the next
/// one has that table's changes in the WAL only. Recovery must find them.
#[cfg(target_os = "linux")]
#[test]
fn a_crash_after_a_deferring_checkpoint_recovers_every_change() {
    const CHILD: &str = "REDDB_TEST_READER_DEFERRAL_CRASH_PATH";
    const AFTER: u64 = 300;
    if let Some(path) = std::env::var_os(CHILD) {
        let deadline = Deadline::new("crash child", Duration::from_secs(240));
        let runtime = open(Path::new(&path));
        deadline.step("prepare");
        prepare(&runtime);
        deadline.step("hold a scan");
        let _scan = HeldScan::start(&runtime, None);
        deadline.step("deferring checkpoint");
        runtime
            .scheduled_checkpoint()
            .expect("deferring checkpoint");
        assert_eq!(of_ratings(take_deferred_collections()).len(), 1);
        deadline.step("inserts after the deferring checkpoint");
        load_scored(&runtime, ROWS, ROWS + AFTER);
        deadline.step("exit");
        std::process::exit(86);
    }
    let deadline = Deadline::new("crash parent", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("crashed.rdb");
    let mut child = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "storage::unified::store::checkpoint_delta::reader_deferral_tests::a_crash_after_a_deferring_checkpoint_recovers_every_change",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("crash child");
    // The child aborts itself on its own deadline; this one covers a child
    // that cannot even do that.
    let started = Instant::now();
    while child.try_wait().expect("child status").is_none() {
        if started.elapsed() > Duration::from_secs(300) {
            let _ = child.kill();
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let output = child.wait_with_output().expect("crash child output");
    assert_eq!(
        output.status.code(),
        Some(86),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    deadline.step("recover");
    let recovered = open(&path);
    assert_eq!(state(&recovered), expected(AFTER));
    deadline.step("checkpoint after recovery");
    recovered
        .scheduled_checkpoint()
        .expect("checkpoint after recovery");
    drop(recovered);
    deadline.step("reopen");
    let reopened = open(&path);
    assert_eq!(state(&reopened), expected(AFTER));
}

/// Rows of score 1, the way the writers insert them.
fn load_scored(runtime: &RedDBRuntime, from: u64, to: u64) {
    for id in from..to {
        runtime
            .execute_query(&format!(
                "INSERT INTO ratings (id, score, payload) VALUES ({id}, 1, 'w')"
            ))
            .expect("insert");
    }
}

/// A scan that never ends: no checkpoint copies the table for it or holds the
/// writers longer than its bounded wait, and the WAL kept for the table stops
/// at its bound, past which the table is published as before deferral.
#[test]
fn a_scan_that_never_ends_is_deferred_within_bounds_and_the_wal_stops_growing() {
    let deadline = Deadline::new(
        "a_scan_that_never_ends_is_deferred_within_bounds_and_the_wal_stops_growing",
        Duration::from_secs(300),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("endless.rdb");
    let runtime = open(&path);
    prepare(&runtime);
    let scan = HeldScan::start(&runtime, None);

    let mut inserted = 0;
    let mut wal_bytes = Vec::new();
    for checkpoint in 1..=5 {
        deadline.step(format!("writers before checkpoint {checkpoint}"));
        let writers = Writers::start(&runtime, ROWS + inserted);
        deadline.step(format!("checkpoint {checkpoint}"));
        let started = Instant::now();
        runtime.scheduled_checkpoint().expect("checkpoint");
        let took = started.elapsed();
        let (written, longest_wait) = writers.stop();
        inserted += written;
        eprintln!(
            "checkpoint {checkpoint} with an endless scan: {took:?}, longest statement wait {longest_wait:?}"
        );
        assert!(of_ratings(take_republished_collections()).is_empty());
        assert_eq!(of_ratings(take_deferred_collections()).len(), 1);
        // The first three give up at once; later ones wait a second for the
        // readers, with new ones queued, before they give up again.
        let bound = if checkpoint <= 3 {
            Duration::from_millis(1_500)
        } else {
            Duration::from_millis(2_500)
        };
        assert!(took < bound, "checkpoint {checkpoint} took {took:?}");
        assert!(
            longest_wait < bound,
            "checkpoint {checkpoint}: a statement waited {longest_wait:?}"
        );
        let stats = runtime.db().store().checkpoint_deferral_stats();
        assert_eq!(stats.deferrals_total, checkpoint);
        wal_bytes.push(stats.retained_wal_bytes);
    }
    assert!(
        wal_bytes.windows(2).all(|pair| pair[0] <= pair[1]),
        "the kept WAL shrank while deferred: {wal_bytes:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));

    // The WAL reaches its bound: the next checkpoint defers nothing and cuts
    // it. As before deferral, it waits for the scan to install what it
    // publishes; this scan ends a little later.
    set_reader_deferral_wal_bytes_max_for_test(*wal_bytes.last().unwrap());
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        scan.release();
    });
    deadline.step("checkpoint at the WAL bound");
    runtime
        .scheduled_checkpoint()
        .expect("checkpoint at the bound");
    set_reader_deferral_wal_bytes_max_for_test(0);
    release.join().expect("release thread");
    assert!(of_ratings(take_deferred_collections()).is_empty());
    take_republished_collections();
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(stats.deferred_collections, 0);
    assert_eq!(
        stats.retained_wal_bytes, 0,
        "the WAL was not cut: {stats:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));
    drop(runtime);
    deadline.step("reopen");
    let reopened = open(&path);
    assert_eq!(state(&reopened), expected(inserted));
}

/// Without a reader nothing changes: the checkpoint writes the delta and
/// cuts the WAL.
#[test]
fn without_a_reader_the_checkpoint_writes_the_delta_and_cuts_the_wal() {
    let _deadline = Deadline::new(
        "without_a_reader_the_checkpoint_writes_the_delta_and_cuts_the_wal",
        Duration::from_secs(180),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open(&directory.path().join("plain.rdb"));
    prepare(&runtime);
    runtime.scheduled_checkpoint().expect("checkpoint");
    assert!(of_ratings(take_republished_collections()).is_empty());
    assert!(of_ratings(take_deferred_collections()).is_empty());
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(stats.deferrals_total, 0);
    assert_eq!(stats.retained_wal_bytes, 0);
    assert_eq!(state(&runtime), expected(0));
}

/// An explicit checkpoint, which backups and snapshots take before copying
/// the data file, never leaves a change outside of it.
#[test]
fn an_explicit_checkpoint_never_defers() {
    let _deadline = Deadline::new(
        "an_explicit_checkpoint_never_defers",
        Duration::from_secs(180),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open(&directory.path().join("explicit.rdb"));
    prepare(&runtime);
    let scan = HeldScan::start(&runtime, Some(Duration::from_millis(1_500)));
    runtime.checkpoint().expect("checkpoint");
    scan.release();
    assert!(of_ratings(take_deferred_collections()).is_empty());
    assert_eq!(
        runtime
            .db()
            .store()
            .checkpoint_deferral_stats()
            .retained_wal_bytes,
        0
    );
    assert_eq!(state(&runtime), expected(0));
}
