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
    arm_checkpoint_kill, set_checkpoint_hook, set_reader_deferral_wal_bytes_max_for_test,
    take_deferred_collections, take_republished_collections,
};
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const ROWS: u64 = 30_000;
/// Rows whose score the statements before the checkpoint change.
const UPDATED: u64 = 200;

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
        Self::start_on(runtime, "ratings", hold)
    }

    fn start_on(runtime: &RedDBRuntime, table: &str, hold: Option<Duration>) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection(table)
            .expect("scanned table");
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

    /// A reader that holds the base's lock itself, which a scan does only while
    /// it begins. Installing a copy waits for it.
    fn start_locked(runtime: &RedDBRuntime, table: &str) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection(table)
            .expect("read table");
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            manager
                .try_with_pinned_backing(|_| {
                    let _ = entered.send(());
                    let _ = release_rx.recv();
                    Ok(())
                })
                .expect("reader")
                .expect("the table must have a base");
        });
        entered_rx.recv().expect("the reader began");
        Self { release, thread }
    }

    /// A scan that stops on the first row it visits, resident or not, pinning
    /// the collection's base (and, on a resident row, holding a segment lock).
    fn start_any(runtime: &RedDBRuntime, table: &str, hold: Duration) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection(table)
            .expect("scanned table");
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            manager
                .try_for_each_entity(usize::MAX, |_| {
                    let _ = entered.send(());
                    let _ = release_rx.recv_timeout(hold);
                    false
                })
                .expect("scan");
        });
        entered_rx.recv().expect("the scan began");
        Self { release, thread }
    }

    /// A scan of a table that has no base yet: all its rows are resident, and
    /// the scan holds the collection's base lock (empty) and a segment lock
    /// while it is stopped, so no insert into that table can run meanwhile.
    fn start_resident(runtime: &RedDBRuntime, table: &str, hold: Duration) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection(table)
            .expect("scanned table");
        assert!(!manager.has_backing(), "the table must have no base yet");
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            manager
                .try_for_each_entity(usize::MAX, |_| {
                    let _ = entered.send(());
                    let _ = release_rx.recv_timeout(hold);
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

    /// Let the scan run until its hold ends on its own, without waiting.
    fn abandon(self) {
        std::mem::forget(self);
    }
}

/// The data tree, the key index and the secondary indexes of each table agree,
/// and its primary key is enforced:
/// - every row of a full scan is found by its key, and only it: every key of
///   a table of up to 3,000 rows; beyond that the first and last 50 and every
///   127th key;
/// - for up to 12 score values, `WHERE score = v` (the index on `score` where
///   there is one) finds exactly the rows the scan has with that score;
/// - inserting a row with an existing key fails, and the row is unchanged.
fn check_invariants(runtime: &RedDBRuntime, tables: &[String], context: &str) {
    check_invariants_on(runtime, tables, "score", true, context);
}

/// `check_invariants` for tables whose indexed column is `column`, with or
/// without a `payload` column.
fn check_invariants_on(
    runtime: &RedDBRuntime,
    tables: &[String],
    column: &str,
    with_payload: bool,
    context: &str,
) {
    for table in tables {
        let payload_column = if with_payload { ", payload" } else { "" };
        let rows: Vec<(i64, i64, String)> = runtime
            .execute_query(&format!(
                "SELECT id, {column}{payload_column} FROM {table} ORDER BY id"
            ))
            .unwrap_or_else(|error| panic!("{context}: scan {table}: {error}"))
            .result
            .records
            .iter()
            .map(|row| {
                let payload = match row.get("payload") {
                    Some(reddb_types::Value::Text(text)) => text.to_string(),
                    None if !with_payload => String::new(),
                    other => panic!("{context}: {table} payload {other:?}"),
                };
                (integer(row.get("id")), integer(row.get(column)), payload)
            })
            .collect();
        let mut ids: Vec<i64> = rows.iter().map(|row| row.0).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(
            ids.len(),
            rows.len(),
            "{context}: {table} scan repeats a key"
        );
        let sampled: Vec<&(i64, i64, String)> = if rows.len() <= 3_000 {
            rows.iter().collect()
        } else {
            rows.iter()
                .enumerate()
                .filter(|(index, _)| *index < 50 || *index >= rows.len() - 50 || index % 127 == 0)
                .map(|(_, row)| row)
                .collect()
        };
        for (id, score, payload) in sampled {
            // The key is not projected: with it the statement is planned as
            // a scan, not as the lookup this checks.
            let found: Vec<i64> = runtime
                .execute_query(&format!("SELECT {column} FROM {table} WHERE id = {id}"))
                .unwrap_or_else(|error| panic!("{context}: {table} id {id}: {error}"))
                .result
                .records
                .iter()
                .map(|row| integer(row.get(column)))
                .collect();
            assert_eq!(
                found,
                vec![*score],
                "{context}: {table} by key {id} ({payload})"
            );
        }
        let mut scores: Vec<i64> = rows.iter().map(|row| row.1).collect();
        scores.sort_unstable();
        scores.dedup();
        for score in scores.iter().take(12) {
            let mut found: Vec<i64> = runtime
                .execute_query(&format!("SELECT id FROM {table} WHERE {column} = {score}"))
                .unwrap_or_else(|error| panic!("{context}: {table} score {score}: {error}"))
                .result
                .records
                .iter()
                .map(|row| integer(row.get("id")))
                .collect();
            found.sort_unstable();
            let expected: Vec<i64> = rows
                .iter()
                .filter(|row| row.1 == *score)
                .map(|row| row.0)
                .collect();
            assert_eq!(found, expected, "{context}: {table} by score {score}");
        }
        if let Some((id, score, _)) = rows.first() {
            let duplicate = runtime.execute_query(&if with_payload {
                format!(
                    "INSERT INTO {table} (id, {column}, payload) VALUES ({id}, -7, 'duplicate')"
                )
            } else {
                format!("INSERT INTO {table} (id, {column}) VALUES ({id}, -7)")
            });
            assert!(
                duplicate
                    .as_ref()
                    .is_err_and(|error| error.to_string().contains("primary key")),
                "{context}: {table} took a second row with key {id}: {:?}",
                duplicate.map(|result| result.affected_rows)
            );
            let still: Vec<i64> = runtime
                .execute_query(&format!("SELECT {column} FROM {table} WHERE id = {id}"))
                .expect("lookup after the duplicate")
                .result
                .records
                .iter()
                .map(|row| integer(row.get(column)))
                .collect();
            assert_eq!(
                still,
                vec![*score],
                "{context}: {table} key {id} after the duplicate"
            );
        }
    }
}

/// Statements that insert one row at a time into `ratings` and `side` and
/// record the longest any of them waited.
struct Writers {
    progress: mpsc::Receiver<()>,
    stop: Arc<AtomicBool>,
    inserted: Arc<AtomicU64>,
    thread: std::thread::JoinHandle<Duration>,
}

impl Writers {
    fn start(runtime: &RedDBRuntime, first_id: u64) -> Self {
        let runtime = runtime.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let inserted = Arc::new(AtomicU64::new(0));
        let (notify, progress) = mpsc::sync_channel(1);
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
                    // Coalesce notifications without ever blocking the writer.
                    let _ = notify.try_send(());
                    id += 1;
                    std::thread::sleep(Duration::from_millis(2));
                }
                longest
            })
        };
        // Let them reach their steady pace before the checkpoint.
        while inserted.load(Ordering::Acquire) < 5 {
            progress.recv().expect("writer stopped during startup");
        }
        Self {
            progress,
            stop,
            inserted,
            thread,
        }
    }

    fn wait_for_progress(&self) {
        let before = self.inserted.load(Ordering::Acquire);
        while self.inserted.load(Ordering::Acquire) == before {
            self.progress.recv().expect("concurrent writer stopped");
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
                // Straight to the file descriptor: the test harness captures
                // `eprintln!`, and loses it when the process aborts.
                use std::io::Write;
                let report = format!(
                    "{test}: still at `{step}` after {limit:?}; threads:\n{}\n{}\n",
                    thread_states(),
                    thread_stacks()
                );
                let _ = std::io::stderr().write_all(report.as_bytes());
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
/// when the machine has it. gdb stops every thread of this process, the one
/// waiting for it included, so its output goes to a file: through a pipe it
/// would fill the pipe and wait for a reader it has stopped.
fn thread_stacks() -> String {
    let path = std::env::temp_dir().join(format!("deferral-stacks-{}.txt", std::process::id()));
    let Ok(file) = std::fs::File::create(&path) else {
        return "(no file for the stacks)".into();
    };
    let errors = file.try_clone().expect("stack file");
    let status = std::process::Command::new("timeout")
        .args([
            "-s",
            "KILL",
            "300",
            "gdb",
            "-p",
            &std::process::id().to_string(),
        ])
        .args(["-batch", "-nx", "-ex", "thread apply all bt 40"])
        .stdin(std::process::Stdio::null())
        .stdout(file)
        .stderr(errors)
        .status();
    let stacks = std::fs::read_to_string(&path).unwrap_or_default();
    let _ = std::fs::remove_file(&path);
    format!("{status:?}\n{stacks}")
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
    // Keep the scan pinned until both the checkpoint and a subsequent write finish.
    let scan = HeldScan::start(&runtime, None);
    deadline.step("start writers");
    let writers = Writers::start(&runtime, ROWS);
    let started = Instant::now();
    deadline.step("deferring checkpoint");
    runtime
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
        .expect("checkpoint");
    let checkpoint = started.elapsed();
    deadline.step("write while the deferred table is still pinned");
    writers.wait_for_progress();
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
    // Enforce the latency budget on optimized builds. Progress above is required on every build.
    if !cfg!(debug_assertions) {
        assert!(
            checkpoint < Duration::from_millis(1_500),
            "the checkpoint took {checkpoint:?} with the scan held"
        );
        assert!(
            longest_wait < Duration::from_millis(1_500),
            "a statement waited {longest_wait:?} on the checkpoint"
        );
    }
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
    runtime
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
        .expect("next checkpoint");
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
            .checkpoint_deferring_read_collections()
            .map(|deferred| deferred.expect("deferral available"))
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
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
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
/// writers longer than its bounded wait, also with the WAL past its bound. The
/// first one after the scan publishes the table and cuts the WAL.
#[test]
fn a_scan_that_never_ends_is_deferred_until_it_ends() {
    let deadline = Deadline::new(
        "a_scan_that_never_ends_is_deferred_until_it_ends",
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
        let due = runtime.db().store().deferral_due();
        assert_eq!(due, checkpoint > 3);
        let wait = if due {
            Duration::from_secs(1)
        } else {
            Duration::from_millis(50)
        };
        assert_eq!(super::deferrable_backing_wait(due), wait);
        let started = Instant::now();
        runtime
            .checkpoint_deferring_read_collections()
            .map(|deferred| deferred.expect("deferral available"))
            .expect("checkpoint");
        let took = started.elapsed();
        deadline.step(format!(
            "write after checkpoint {checkpoint} with the scan still pinned"
        ));
        writers.wait_for_progress();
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
        if std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some() {
            assert!(took < bound, "checkpoint {checkpoint} took {took:?}");
            assert!(
                longest_wait < bound,
                "checkpoint {checkpoint}: a statement waited {longest_wait:?}"
            );
        }
        let stats = runtime.db().store().checkpoint_deferral_stats();
        assert_eq!(stats.deferrals_total, checkpoint);
        assert_eq!(stats.deferred_collections, 1);
        assert!(stats.retained_wal_bytes > 0);
        wal_bytes.push(stats.retained_wal_bytes);
    }
    assert!(
        wal_bytes.windows(2).all(|pair| pair[0] <= pair[1]),
        "the kept WAL shrank while deferred: {wal_bytes:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));

    // At the bound of the WAL the scan is left alone as well.
    set_reader_deferral_wal_bytes_max_for_test(*wal_bytes.last().unwrap());
    deadline.step("checkpoint at the WAL bound");
    let started = Instant::now();
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
        .expect("checkpoint at the bound");
    eprintln!("checkpoint at the WAL bound: {:?}", started.elapsed());
    assert_eq!(deferred, vec!["ratings".to_string()]);
    assert!(of_ratings(take_republished_collections()).is_empty());
    assert_eq!(of_ratings(take_deferred_collections()).len(), 1);
    assert!(
        runtime
            .db()
            .store()
            .checkpoint_deferral_stats()
            .retained_wal_bytes
            > 0
    );

    scan.release();
    deadline.step("checkpoint after the scan");
    runtime
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
        .expect("checkpoint after the scan");
    set_reader_deferral_wal_bytes_max_for_test(0);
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

/// Scans of a table that overlap without a gap leave no moment in which it is
/// free. Checkpoints defer it a few times, and then one makes new scans queue
/// behind it for a moment: the table is published and the WAL cut.
#[test]
fn a_table_that_is_always_read_is_still_saved() {
    let deadline = Deadline::new(
        "a_table_that_is_always_read_is_still_saved",
        Duration::from_secs(300),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("read.rdb");
    let runtime = open(&path);
    prepare(&runtime);
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    let readers: Vec<_> = [230, 310, 370, 430]
        .into_iter()
        .map(|hold| {
            let (runtime, stop, reads) = (runtime.clone(), Arc::clone(&stop), Arc::clone(&reads));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let HeldScan { release, thread } =
                        HeldScan::start(&runtime, Some(Duration::from_millis(hold)));
                    thread.join().expect("scan");
                    drop(release);
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    while reads.load(Ordering::Relaxed) < 8 {
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut inserted = 0;
    let mut deferrals = 0;
    for checkpoint in 1..=8 {
        deadline.step(format!("checkpoint {checkpoint} beside the scans"));
        load_scored(&runtime, ROWS + inserted, ROWS + inserted + 20);
        inserted += 20;
        let started = Instant::now();
        let deferred = runtime
            .checkpoint_deferring_read_collections()
            .map(|deferred| deferred.expect("deferral available"))
            .expect("checkpoint");
        eprintln!(
            "checkpoint {checkpoint}: {:?}, deferred {deferred:?}, {} scans ended",
            started.elapsed(),
            reads.load(Ordering::Relaxed)
        );
        if deferred.is_empty() {
            break;
        }
        deferrals += 1;
    }
    let stats = runtime.db().store().checkpoint_deferral_stats();
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().expect("reader");
    }
    assert!(deferrals >= 1, "the scans left a gap");
    assert!(deferrals < 8, "the table was never saved");
    assert_eq!(stats.retained_wal_bytes, 0, "the WAL was not cut");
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
    runtime
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
        .expect("checkpoint");
    assert!(of_ratings(take_republished_collections()).is_empty());
    assert!(of_ratings(take_deferred_collections()).is_empty());
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(stats.deferrals_total, 0);
    assert_eq!(stats.retained_wal_bytes, 0);
    assert_eq!(state(&runtime), expected(0));
}

/// A planned stop finds statements that still read. It must not copy the
/// table they hold: the changes are in the WAL, and the next start has them
/// (B-810, where such a stop took six minutes).
#[test]
fn a_stop_defers_a_table_a_scan_holds_and_the_next_start_has_its_changes() {
    let deadline = Deadline::new(
        "a_stop_defers_a_table_a_scan_holds_and_the_next_start_has_its_changes",
        Duration::from_secs(240),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("stopped.rdb");
    let runtime = open(&path);
    prepare(&runtime);

    deadline.step("stop with a scan held");
    let scan = HeldScan::start(&runtime, None);
    let started = Instant::now();
    let report = runtime.graceful_shutdown(false).expect("stop");
    let stop = started.elapsed();
    eprintln!("stop with a scan held: {stop:?}");
    assert!(report.flushed_wal, "{report:?}");
    let republished = of_ratings(take_republished_collections());
    assert!(
        republished.is_empty(),
        "the stop copied the table: {republished:?}"
    );
    assert_eq!(of_ratings(take_deferred_collections()).len(), 1);
    scan.release();
    drop(runtime);

    deadline.step("start again");
    let reopened = open(&path);
    assert_eq!(state(&reopened), expected(0));
    check_invariants(&reopened, &["ratings".to_owned()], "after the stop");

    deadline.step("stop without a reader");
    reopened
        .execute_query(&format!(
            "INSERT INTO ratings (id, score, payload) VALUES ({ROWS}, 1, 'after')"
        ))
        .expect("insert after");
    reopened.graceful_shutdown(false).expect("second stop");
    assert!(of_ratings(take_deferred_collections()).is_empty());
    let stats = reopened.db().store().checkpoint_deferral_stats();
    assert_eq!(
        stats.retained_wal_bytes, 0,
        "the WAL was not cut: {stats:?}"
    );
    drop(reopened);

    deadline.step("last start");
    assert_eq!(state(&open(&path)), expected(1));
}

/// The size and the settings of the reported stop (B-810): 500,000 rows with
/// an index in a single file with bounded disk residency, a vault and a login,
/// and a reader that never ends. Run an optimized build with `--ignored`.
#[test]
#[ignore = "loads 500,000 rows"]
fn a_stop_beside_a_reader_of_500_000_rows_takes_less_than_ten_seconds() {
    const LARGE: u64 = 500_000;
    let deadline = Deadline::new(
        "a_stop_beside_a_reader_of_500_000_rows_takes_less_than_ten_seconds",
        Duration::from_secs(3_000),
    );
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("large.rdb");
    let open = || {
        let mut options = RedDBOptions::persistent(&path)
            .with_storage_profile(crate::storage::StorageProfileSelection::embedded_single_file())
            .expect("a single file")
            .with_memory_budget(3 * 1024 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        options.auth.enabled = true;
        options.auth.vault_enabled = true;
        options.auth.require_auth = true;
        let mut runtime = RedDBRuntime::with_options(options.clone()).expect("open runtime");
        runtime.stop_background_tasks_for_test();
        let pager = runtime.db().store().pager().cloned().expect("pager");
        let auth =
            crate::auth::AuthStore::with_vault_passphrase(options.auth, pager, "B-810").unwrap();
        if auth.needs_bootstrap() {
            auth.bootstrap("ops", "hunter2").expect("administrator");
        }
        assert!(auth.is_vault_backed());
        runtime.set_auth_store(Arc::new(auth));
        runtime
    };
    crate::runtime::execution_context::set_current_auth_identity(
        "ops".into(),
        crate::auth::Role::Admin,
    );
    let runtime = open();
    for sql in [
        "CREATE TABLE ratings (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)",
        "CREATE INDEX ratings_score ON ratings (score)",
    ] {
        runtime.execute_query(sql).expect("schema");
    }
    deadline.step("load");
    load(&runtime, "ratings", 0, LARGE);
    runtime.checkpoint().expect("baseline checkpoint");
    runtime
        .execute_query("UPDATE ratings SET score = score + 100 WHERE id < 2000")
        .expect("change rows");
    let before = state(&runtime);
    assert_eq!(before.0, LARGE);
    take_republished_collections();
    take_deferred_collections();

    deadline.step("stop");
    let scan = HeldScan::start(&runtime, None);
    let started = Instant::now();
    runtime.graceful_shutdown(false).expect("stop");
    let stop = started.elapsed();
    eprintln!("stop beside a reader of {LARGE} rows: {stop:?}");
    eprintln!("copied: {:?}", take_republished_collections());
    scan.release();
    drop(runtime);

    deadline.step("start again");
    let started = Instant::now();
    let reopened = open();
    eprintln!("next start: {:?}", started.elapsed());
    assert_eq!(state(&reopened), before);
    assert_eq!(
        scalar(
            &reopened,
            "SELECT COUNT(*) AS n FROM ratings WHERE score >= 100"
        ),
        2_000
    );
    assert!(stop < Duration::from_secs(10), "the stop took {stop:?}");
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

// ---------------------------------------------------------------------------
// Durability of a deferral: a process killed (SIGKILL) at any point between a
// checkpoint that defers a table and the checkpoint that finally publishes it
// recovers every committed change, row by row, by key and through indexes.
// ---------------------------------------------------------------------------

/// The committed contents the store must hold: table -> id -> (score, payload).
type Model = std::collections::BTreeMap<String, std::collections::BTreeMap<i64, (i64, String)>>;

/// Statements applied to the store and to the model alike.
struct Scenario<'a> {
    runtime: &'a RedDBRuntime,
    model: Model,
}

impl Scenario<'_> {
    fn sql(&self, sql: &str) {
        self.runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    fn create(&mut self, table: &str) {
        self.sql(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)"
        ));
        self.model.insert(table.into(), Default::default());
    }

    fn drop_table(&mut self, table: &str) {
        self.sql(&format!("DROP TABLE {table}"));
        self.model.remove(table);
    }

    fn truncate(&mut self, table: &str) {
        self.sql(&format!("TRUNCATE TABLE {table}"));
        self.model.get_mut(table).expect("table").clear();
    }

    fn insert(&mut self, table: &str, ids: std::ops::Range<i64>, score: impl Fn(i64) -> i64) {
        let ids: Vec<i64> = ids.collect();
        for chunk in ids.chunks(512) {
            let values = chunk
                .iter()
                .map(|id| format!("({id}, {}, 'p-{table}-{id}')", score(*id)))
                .collect::<Vec<_>>()
                .join(",");
            self.sql(&format!(
                "INSERT INTO {table} (id, score, payload) VALUES {values}"
            ));
            let rows = self.model.get_mut(table).expect("table");
            for id in chunk {
                rows.insert(*id, (score(*id), format!("p-{table}-{id}")));
            }
        }
    }

    fn add_score(&mut self, table: &str, ids: std::ops::Range<i64>, delta: i64) {
        self.sql(&format!(
            "UPDATE {table} SET score = score + {delta} WHERE id >= {} AND id < {}",
            ids.start, ids.end
        ));
        for (_, row) in self.model.get_mut(table).expect("table").range_mut(ids) {
            row.0 += delta;
        }
    }

    fn delete(&mut self, table: &str, ids: std::ops::Range<i64>) {
        self.sql(&format!(
            "DELETE FROM {table} WHERE id >= {} AND id < {}",
            ids.start, ids.end
        ));
        let rows = self.model.get_mut(table).expect("table");
        for id in ids {
            rows.remove(&id);
        }
    }

    /// Record what is committed now, for the parent to check after the kill.
    fn save(&self, directory: &Path) {
        let mut text = String::new();
        for (table, rows) in &self.model {
            text.push_str(&format!("table\t{table}\n"));
            for (id, (score, payload)) in rows {
                text.push_str(&format!("{id}\t{score}\t{payload}\n"));
            }
        }
        let path = directory.join("model.txt");
        std::fs::write(path.with_extension("tmp"), text).expect("write model");
        std::fs::rename(path.with_extension("tmp"), path).expect("publish model");
    }
}

fn load_model(directory: &Path) -> Model {
    let text = std::fs::read_to_string(directory.join("model.txt")).expect("model");
    let mut model = Model::new();
    let mut table = String::new();
    for line in text.lines() {
        if let Some(name) = line.strip_prefix("table\t") {
            table = name.to_owned();
            model.insert(table.clone(), Default::default());
            continue;
        }
        let mut fields = line.splitn(3, '\t');
        let id = fields.next().unwrap().parse().unwrap();
        let score = fields.next().unwrap().parse().unwrap();
        let payload = fields.next().unwrap().to_owned();
        model.get_mut(&table).unwrap().insert(id, (score, payload));
    }
    model
}

fn integer(value: Option<&reddb_types::Value>) -> i64 {
    match value {
        Some(reddb_types::Value::Integer(value)) => *value,
        Some(reddb_types::Value::UnsignedInteger(value)) => *value as i64,
        other => panic!("not an integer: {other:?}"),
    }
}

/// The store holds exactly `model`: every row of every table in order, each
/// sampled key by lookup, the scores through the index on `ratings.score`, and
/// no table the model does not have.
fn verify(runtime: &RedDBRuntime, model: &Model, context: &str) {
    for (table, rows) in model {
        let result = runtime
            .execute_query(&format!(
                "SELECT id, score, payload FROM {table} ORDER BY id"
            ))
            .unwrap_or_else(|error| panic!("{context}: scan {table}: {error}"));
        let found: Vec<(i64, i64, String)> = result
            .result
            .records
            .iter()
            .map(|row| {
                (
                    integer(row.get("id")),
                    integer(row.get("score")),
                    match row.get("payload") {
                        Some(reddb_types::Value::Text(text)) => text.to_string(),
                        other => panic!("{context}: payload {other:?}"),
                    },
                )
            })
            .collect();
        let expected: Vec<(i64, i64, String)> = rows
            .iter()
            .map(|(id, (score, payload))| (*id, *score, payload.clone()))
            .collect();
        if found != expected {
            let first = found
                .iter()
                .zip(&expected)
                .position(|(found, expected)| found != expected);
            panic!(
                "{context}: {table} has {} rows, expected {}; first difference at {first:?}: {:?} vs {:?}",
                found.len(),
                expected.len(),
                first.map(|index| &found[index]),
                first.map(|index| &expected[index]),
            );
        }
        // Lookups by key: present rows, and removed or never-written ones.
        let mut keys: Vec<i64> = rows.keys().copied().step_by(97).collect();
        // Not -1: a cached plan answers `WHERE id = -1` with the row of id 1,
        // with or without any deferral (reddb#3145).
        keys.push(1_000_000);
        keys.extend(1_000..1_003);
        for key in keys {
            let records = runtime
                .execute_query(&format!("SELECT score FROM {table} WHERE id = {key}"))
                .unwrap_or_else(|error| panic!("{context}: lookup {table} {key}: {error}"))
                .result
                .records;
            let found = records.first().map(|row| integer(row.get("score")));
            assert_eq!(
                found,
                rows.get(&key).map(|row| row.0),
                "{context}: {table} id {key} by key"
            );
        }
    }
    if let Some(rows) = model.get("ratings") {
        // Through the index on `payload`, declared while the table was deferred.
        {
            for id in [5i64, 1_050, 5_005, ROWS as i64 + 60] {
                let found: Vec<i64> = runtime
                    .execute_query(&format!(
                        "SELECT id FROM ratings WHERE payload = 'p-ratings-{id}'"
                    ))
                    .unwrap_or_else(|error| panic!("{context}: payload {id}: {error}"))
                    .result
                    .records
                    .iter()
                    .map(|row| integer(row.get("id")))
                    .collect();
                let expected: Vec<i64> = rows.get(&id).map(|_| id).into_iter().collect();
                assert_eq!(found, expected, "{context}: ratings with payload of {id}");
            }
        }
        for score in [3, 103, 1_003, 7_003] {
            // Compared as a set: with an index on `score`, `ORDER BY id`
            // here does not come back in id order, with or without a
            // deferral (`the_deferral_scenario_without_deferral`); that is a
            // defect of the query, not of what the store holds.
            let mut found: Vec<i64> = runtime
                .execute_query(&format!(
                    "SELECT id FROM ratings WHERE score = {score} ORDER BY id"
                ))
                .unwrap_or_else(|error| panic!("{context}: index scan {score}: {error}"))
                .result
                .records
                .iter()
                .map(|row| integer(row.get("id")))
                .collect();
            found.sort_unstable();
            let expected: Vec<i64> = rows
                .iter()
                .filter(|(_, row)| row.0 == score)
                .map(|(id, _)| *id)
                .collect();
            if found != expected {
                let found_set: std::collections::BTreeSet<_> = found.iter().collect();
                let expected_set: std::collections::BTreeSet<_> = expected.iter().collect();
                panic!(
                    "{context}: ratings with score {score}: missing {:?}, extra {:?}, {} found, {} expected",
                    expected_set.difference(&found_set).collect::<Vec<_>>(),
                    found_set.difference(&expected_set).collect::<Vec<_>>(),
                    found.len(),
                    expected.len()
                );
            }
        }
    }
    for gone in ["doomed", "transient"] {
        if !model.contains_key(gone) {
            assert!(
                runtime
                    .execute_query(&format!("SELECT id FROM {gone}"))
                    .map_or(true, |result| result.result.records.is_empty()),
                "{context}: dropped table {gone} came back"
            );
        }
    }
}

/// How the store of a scenario is configured.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Profile {
    /// Bounded disk residency, as the control stores run: scans hold bases
    /// and checkpoints defer.
    Bounded,
    /// No bounded residency: no base to hold, nothing deferred, but the WAL
    /// images kept for deltas (`finish_paged_write`) are exercised.
    Unbounded,
    /// Bounded, with strict checkpoints and no scans.
    Control,
}

fn open_profile(path: &Path, profile: Profile) -> RedDBRuntime {
    if profile != Profile::Unbounded {
        return open(path);
    }
    // A paged, operational store (the server's layout), without bounded
    // residency: the default persistent options are a single embedded file,
    // which a checkpoint rewrites whole and never publishes in pages.
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_storage_profile(
                crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("paged profile")
            // Every row stays resident without bounded residency, and the
            // scenario's tables with their WAL replay outgrow 64 MiB.
            .with_memory_budget(256 * 1024 * 1024),
    )
    .expect("open runtime");
    runtime.stop_background_tasks_for_test();
    assert!(
        runtime.db().is_paged(),
        "the unbounded profile must be paged"
    );
    runtime
}

fn kill_now() -> ! {
    #[cfg(unix)]
    {
        // SAFETY: sends a signal to this process; touches no memory.
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
        unreachable!("SIGKILL returned");
    }
    #[cfg(not(unix))]
    std::process::abort()
}

/// Inserts one row at a time into `concurrent` while a checkpoint runs, and
/// records each id after its statement returned: those must survive a kill.
struct ConcurrentWriter {
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<()>,
}

impl ConcurrentWriter {
    fn start(runtime: &RedDBRuntime, directory: &Path) -> Self {
        let runtime = runtime.clone();
        let log_path = directory.join("concurrent.log");
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                use std::io::Write;
                let mut log = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&log_path)
                    .expect("concurrent log");
                let mut next: u64 = std::fs::read_to_string(&log_path)
                    .map(|text| text.lines().count() as u64)
                    .unwrap_or(0);
                while !stop.load(Ordering::Acquire) {
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO concurrent (id, score, payload) VALUES ({next}, 1, 'c')"
                        ))
                        .expect("concurrent insert");
                    writeln!(log, "{next}").expect("log");
                    log.flush().expect("flush");
                    next += 1;
                    std::thread::sleep(Duration::from_millis(3));
                }
            })
        };
        Self { stop, thread }
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Release);
        self.thread.join().expect("concurrent writer");
    }
}

/// Every insert into `concurrent` that returned is there; at most the one in
/// flight when the process died is there besides.
fn verify_concurrent(runtime: &RedDBRuntime, directory: &Path, context: &str) {
    let returned = std::fs::read_to_string(directory.join("concurrent.log"))
        .map(|text| text.lines().count() as i64)
        .unwrap_or(0);
    let found: Vec<i64> = runtime
        .execute_query("SELECT id FROM concurrent ORDER BY id")
        .unwrap_or_else(|error| panic!("{context}: concurrent: {error}"))
        .result
        .records
        .iter()
        .map(|row| integer(row.get("id")))
        .collect();
    let prefix = found.len() as i64;
    assert!(
        found.iter().copied().eq(0..prefix) && (returned..=returned + 1).contains(&prefix),
        "{context}: {returned} concurrent inserts returned, found {prefix}: {:?}",
        &found[..found.len().min(20)]
    );
}

/// The scenario, run in a child process: `stage` names where it is killed:
/// `<checkpoint>:<point>` inside a checkpoint (see `arm_checkpoint_kill`), or
/// `after-<checkpoint>` right after it.
fn deferral_scenario(directory: &Path, stage: Option<&str>, profile: Profile, deadline: &Deadline) {
    let scans_held = profile == Profile::Bounded;
    let runtime = open_profile(&directory.join("store.rdb"), profile);
    let mut scenario = Scenario {
        runtime: &runtime,
        model: Model::new(),
    };
    let checkpoint = |scenario: &Scenario, name: &str, deferring: bool| {
        deadline.step(format!("checkpoint {name}"));
        // What is committed before a checkpoint is what must survive it.
        scenario.save(directory);
        let point = stage
            .and_then(|stage| stage.strip_prefix(name))
            .and_then(|rest| rest.strip_prefix(':'));
        let point: Option<&'static str> = point.map(|point| match point {
            "collections" => "collections",
            "published" => "published",
            "cut" => "cut",
            other => panic!("unknown kill point {other}"),
        });
        // Writes keep arriving while the checkpoint runs.
        let writer =
            (name != "baseline").then(|| ConcurrentWriter::start(scenario.runtime, directory));
        arm_checkpoint_kill(point);
        let deferred = if deferring && profile != Profile::Control {
            scenario
                .runtime
                .checkpoint_deferring_read_collections()
                .expect("deferring checkpoint")
                .expect("deferral available")
        } else {
            scenario.runtime.checkpoint().expect("checkpoint");
            Vec::new()
        };
        arm_checkpoint_kill(None);
        if let Some(writer) = writer {
            writer.stop();
        }
        assert!(
            point.is_none(),
            "the kill at {name}:{point:?} was not reached"
        );
        // Not with the two transactions of the first deferral still open:
        // lookups by key are then answered by scans (about 250 ms each in a
        // debug build), and the check is made once they end instead.
        if stage.is_none() && name != "first-deferral" {
            check_invariants(
                scenario.runtime,
                &scenario.tables(),
                &format!("{profile:?} after checkpoint {name}"),
            );
        }
        deferred
    };
    let stop_after = |scenario: &Scenario, name: &str| {
        if stage == Some(name) {
            scenario.save(directory);
            kill_now();
        }
    };
    let expect_deferred = |deferred: Vec<String>, expected: &[&str], context: &str| {
        let expected: Vec<String> = if scans_held {
            expected.iter().map(|name| name.to_string()).collect()
        } else {
            Vec::new()
        };
        assert_eq!(deferred, expected, "{context}");
    };

    // A table that will be deferred, with an index, and others beside it.
    deadline.step("setup");
    scenario.create("ratings");
    scenario.insert("ratings", 0..ROWS as i64, |id| id % 7);
    scenario.sql("CREATE INDEX ratings_score ON ratings (score)");
    scenario.create("side");
    scenario.insert("side", 0..2_000, |id| id % 5);
    scenario.create("doomed");
    scenario.insert("doomed", 0..100, |id| id);
    // Large enough that changing every row overflows a delta: copied.
    scenario.create("copied");
    let copied = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 1;
    scenario.insert("copied", 0..copied, |id| id % 5);
    scenario.sql("CREATE INDEX copied_score ON copied (score)");
    scenario.sql("CREATE TABLE concurrent (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    checkpoint(&scenario, "baseline", false);

    // Changes of every kind to the table a scan will hold, and to another
    // that the same checkpoint publishes; one transaction left open across it
    // that commits later, another that rolls back.
    deadline.step("changes before the first deferral");
    scenario.add_score("ratings", 0..UPDATED as i64, 100);
    scenario.delete("ratings", 1_000..1_100);
    scenario.insert("ratings", ROWS as i64..ROWS as i64 + 50, |_| 3);
    scenario.add_score("side", 0..300, 1_000);
    scenario.delete("side", 1_500..1_600);
    {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        // Not in the model: uncommitted until after the first deferral.
        set_current_connection_id(901);
        scenario.sql("BEGIN");
        scenario.sql("UPDATE ratings SET score = score + 7000 WHERE id >= 5000 AND id < 5010");
        set_current_connection_id(902);
        scenario.sql("BEGIN");
        scenario.sql("UPDATE ratings SET score = score + 9000 WHERE id >= 6000 AND id < 6010");
        scenario.sql("DELETE FROM side WHERE id >= 1000 AND id < 1010");
        clear_current_connection_id();
    }
    deadline.step("hold a scan of ratings");
    let scan = scans_held.then(|| HeldScan::start_on(&runtime, "ratings", None));
    let deferred = checkpoint(&scenario, "first-deferral", true);
    expect_deferred(deferred, &["ratings"], "first deferral");
    if let Some(scan) = scan {
        scan.release();
    }
    stop_after(&scenario, "after-first-deferral");

    // Between the two deferrals: one transaction commits and the other rolls
    // back, the deferred table changes again and has its schema and indexes
    // changed, tables are created, truncated and dropped, and another table
    // gets an index.
    deadline.step("between the deferrals");
    {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        set_current_connection_id(901);
        scenario.sql("COMMIT");
        set_current_connection_id(902);
        scenario.sql("ROLLBACK");
        clear_current_connection_id();
        scenario.add_score_model_only("ratings", 5_000..5_010, 7_000);
    }
    if stage.is_none() {
        check_invariants(
            &runtime,
            &scenario.tables(),
            &format!("{profile:?} after the first deferral, transactions ended"),
        );
    }
    scenario.add_score("ratings", 2_000..2_100, 1_000);
    scenario.delete("ratings", 3_000..3_050);
    scenario.insert("ratings", ROWS as i64 + 50..ROWS as i64 + 120, |id| id % 7);
    scenario.sql("ALTER TABLE ratings ADD COLUMN note TEXT");
    scenario.sql("CREATE INDEX ratings_payload ON ratings (payload)");
    scenario.add_score("side", 300..400, 2_000);
    scenario.sql("ALTER TABLE side ADD COLUMN extra INTEGER");
    scenario.sql("CREATE INDEX side_score ON side (score)");
    scenario.create("fresh");
    scenario.insert("fresh", 0..500, |id| id);
    scenario.truncate("fresh");
    scenario.insert("fresh", 0..50, |id| id + 1);
    scenario.create("transient");
    scenario.insert("transient", 0..10, |id| id);
    scenario.drop_table("transient");
    scenario.drop_table("doomed");
    // Every row of `copied` changes: the next checkpoint copies it.
    scenario.add_score("copied", 0..copied, 1);
    // A table created and indexed between the deferrals, first published by
    // the second one while a scan holds it.
    scenario.create("late");
    scenario.insert("late", 0..300, |id| id % 4);
    scenario.sql("CREATE INDEX late_score ON late (score)");

    // Two tables held: the first deferred again, the second for the first time.
    deadline.step("hold scans of ratings and side");
    let scans = scans_held.then(|| {
        (
            HeldScan::start_on(&runtime, "ratings", None),
            HeldScan::start_on(&runtime, "side", None),
        )
    });
    // `late` has no base yet; a scan of it keeps its first base from being
    // installed. A reader of `copied` arrives once the copy is made, before
    // its base is locked for installation: the copy is installed beside it.
    // Held until the checkpoint returns: one that ended during the wait for
    // the scans of `ratings` and `side` let the first base be installed.
    let late_scan =
        scans_held.then(|| HeldScan::start_resident(&runtime, "late", Duration::from_secs(120)));
    if scans_held {
        let reader = runtime.clone();
        set_checkpoint_hook(move || {
            // Every row of `copied` changed and is resident: the scan stops
            // on the first one and keeps the old base for itself.
            HeldScan::start_any(&reader, "copied", Duration::from_secs(3)).abandon();
        });
    }
    let deferred = checkpoint(&scenario, "second-deferral", true);
    if let Some(scan) = late_scan {
        scan.release();
    }
    expect_deferred(deferred, &["ratings", "side"], "second deferral");
    stop_after(&scenario, "after-second-deferral");

    // More changes, then an operator's checkpoint while both scans still run.
    deadline.step("changes before the explicit checkpoint");
    scenario.add_score("ratings", 4_000..4_010, 3);
    scenario.delete("side", 0..10);
    scenario.insert("fresh", 50..60, |id| id);
    // `late` was first published by the second deferral, its base left
    // uninstalled and its indexes published: changing it now gives the
    // explicit checkpoint the delta a table without a base must not take
    // (it would leave the key and score indexes behind the data tree).
    scenario.insert("late", 300..320, |id| id % 4);
    scenario.add_score("late", 0..10, 5);
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        if let Some((ratings_scan, side_scan)) = scans {
            ratings_scan.release();
            side_scan.release();
        }
    });
    checkpoint(&scenario, "explicit", false);
    release.join().expect("release scans");
    assert!(
        runtime
            .db()
            .store()
            .checkpoint_deferred_collections()
            .is_empty(),
        "an explicit checkpoint left a deferral"
    );
    verify(&runtime, &scenario.model, "after the explicit checkpoint");
    verify_concurrent(&runtime, directory, "after the explicit checkpoint");
    scenario.save(directory);
}

impl Scenario<'_> {
    /// Every table the scenario keeps, `concurrent` included.
    fn tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self.model.keys().cloned().collect();
        tables.push("concurrent".into());
        tables
    }

    fn add_score_model_only(&mut self, table: &str, ids: std::ops::Range<i64>, delta: i64) {
        for (_, row) in self.model.get_mut(table).expect("table").range_mut(ids) {
            row.0 += delta;
        }
    }
}

/// The scenario with strict checkpoints and no scans: what the deferral run
/// must match.
#[test]
fn the_deferral_scenario_without_deferral() {
    let deadline = Deadline::new("control scenario", Duration::from_secs(420));
    let directory = tempfile::tempdir().expect("temporary store");
    deferral_scenario(directory.path(), None, Profile::Control, &deadline);
}

/// Run the scenario in a child process killed at `stage`, recover, and
/// compare everything; then a checkpoint that may defer, with a scan held, a
/// reopen, an explicit checkpoint and another reopen, comparing each time.
#[cfg(target_os = "linux")]
fn kill_stage(test: &'static str, stage: Option<&'static str>, profile: Profile) {
    const CHILD: &str = "REDDB_TEST_DEFERRAL_SCENARIO_DIR";
    if let Some(directory) = std::env::var_os(CHILD) {
        let deadline = Deadline::new("deferral scenario child", Duration::from_secs(420));
        deferral_scenario(Path::new(&directory), stage, profile, &deadline);
        std::process::exit(0);
    }
    let deadline = Deadline::new(test, Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let mut child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            &format!("storage::unified::store::checkpoint_delta::reader_deferral_tests::{test}"),
            "--nocapture",
        ])
        .env(CHILD, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("scenario child");
    let started = Instant::now();
    while child.try_wait().expect("child status").is_none() {
        if started.elapsed() > Duration::from_secs(500) {
            let _ = child.kill();
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let output = child.wait_with_output().expect("child output");
    use std::os::unix::process::ExitStatusExt;
    let killed = output.status.signal() == Some(libc::SIGKILL);
    assert!(
        if stage.is_some() {
            killed
        } else {
            output.status.success()
        },
        "stage {stage:?}: {:?}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let model = load_model(directory.path());
    let path = directory.path().join("store.rdb");
    let context = format!("{profile:?} stage {stage:?}");
    deadline.step("recover");
    let tables: Vec<String> = model
        .keys()
        .cloned()
        .chain(std::iter::once("concurrent".to_string()))
        .collect();
    let recovered = open_profile(&path, profile);
    // Without a checkpoint first (B-1056).
    let health = recovered.db().health();
    assert!(health.is_healthy(), "{context}: {:?}", health.issues);
    verify(&recovered, &model, &format!("{context}, recovered"));
    check_invariants(&recovered, &tables, &format!("{context}, recovered"));
    verify_concurrent(
        &recovered,
        directory.path(),
        &format!("{context}, recovered"),
    );
    deadline.step("deferring checkpoint after recovery");
    // Released a little later: recovery may leave more WAL than a deferral
    // may keep, and then this checkpoint copies and waits for the scan.
    let scan = (profile == Profile::Bounded)
        .then(|| HeldScan::start(&recovered, Some(Duration::from_millis(1_500))));
    recovered
        .checkpoint_deferring_read_collections()
        .expect("deferring checkpoint after recovery");
    if let Some(scan) = scan {
        scan.release();
    }
    verify(
        &recovered,
        &model,
        &format!("{context}, deferring checkpoint after recovery"),
    );
    check_invariants(
        &recovered,
        &tables,
        &format!("{context}, deferring checkpoint after recovery"),
    );
    drop(recovered);
    deadline.step("reopen");
    let reopened = open_profile(&path, profile);
    verify(&reopened, &model, &format!("{context}, reopened after it"));
    check_invariants(&reopened, &tables, &format!("{context}, reopened after it"));
    reopened.checkpoint().expect("explicit checkpoint");
    drop(reopened);
    let reopened = open_profile(&path, profile);
    verify(
        &reopened,
        &model,
        &format!("{context}, explicit checkpoint and reopen"),
    );
    check_invariants(
        &reopened,
        &tables,
        &format!("{context}, explicit checkpoint and reopen"),
    );
    verify_concurrent(
        &reopened,
        directory.path(),
        &format!("{context}, at the end"),
    );
}

/// One test per stage, so each fits its own timeout and names what failed.
macro_rules! kill_stage_tests {
    ($($name:ident => $stage:expr, $profile:expr;)*) => {$(
        #[cfg(target_os = "linux")]
        #[test]
        fn $name() {
            kill_stage(stringify!($name), $stage, $profile);
        }
    )*};
}

kill_stage_tests! {
    killed_nowhere => None, Profile::Bounded;
    killed_collecting_the_first_deferral => Some("first-deferral:collections"), Profile::Bounded;
    killed_publishing_the_first_deferral => Some("first-deferral:published"), Profile::Bounded;
    killed_keeping_the_wal_of_the_first_deferral => Some("first-deferral:cut"), Profile::Bounded;
    killed_after_the_first_deferral => Some("after-first-deferral"), Profile::Bounded;
    killed_collecting_the_second_deferral => Some("second-deferral:collections"), Profile::Bounded;
    killed_publishing_the_second_deferral => Some("second-deferral:published"), Profile::Bounded;
    killed_keeping_the_wal_of_the_second_deferral => Some("second-deferral:cut"), Profile::Bounded;
    killed_after_the_second_deferral => Some("after-second-deferral"), Profile::Bounded;
    killed_collecting_the_explicit_checkpoint => Some("explicit:collections"), Profile::Bounded;
    killed_publishing_the_explicit_checkpoint => Some("explicit:published"), Profile::Bounded;
    killed_cutting_the_wal_of_the_explicit_checkpoint => Some("explicit:cut"), Profile::Bounded;
    unbounded_killed_nowhere => None, Profile::Unbounded;
    unbounded_killed_publishing_the_first_checkpoint => Some("first-deferral:published"), Profile::Unbounded;
    unbounded_killed_after_the_first_checkpoint => Some("after-first-deferral"), Profile::Unbounded;
    unbounded_killed_publishing_the_explicit_checkpoint => Some("explicit:published"), Profile::Unbounded;
}

/// Rows of about a kilobyte into `side`, `count` of them from `first`.
fn fill_side(runtime: &RedDBRuntime, first: u64, count: u64) {
    let payload = "x".repeat(1_000);
    for start in (first..first + count).step_by(128) {
        let values = (start..(start + 128).min(first + count))
            .map(|id| format!("({id}, 1, '{payload}')"))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO side (id, score, payload) VALUES {values}"
            ))
            .expect("fill side");
    }
}

/// A store killed with as much WAL as a deferral keeps before it warns
/// recovers under its memory limit. A checkpoint past that size leaves a table
/// that is still read alone, and the first one after the read cuts the WAL.
#[cfg(target_os = "linux")]
#[test]
fn the_wal_kept_for_a_long_read_recovers_under_the_memory_limit() {
    const CHILD: &str = "REDDB_TEST_DEFERRAL_WAL_BOUND_DIR";
    if let Some(directory) = std::env::var_os(CHILD) {
        let deadline = Deadline::new("WAL bound child", Duration::from_secs(420));
        let directory = Path::new(&directory);
        let runtime = open(&directory.join("store.rdb"));
        prepare(&runtime);
        let store = runtime.db().store();
        let limit = store.config().resident_memory_bytes_max.expect("bounded");
        let cap = store.reader_deferral_wal_bytes_max();
        eprintln!("resident limit {limit}, WAL bound {cap}");
        assert!(
            cap <= limit / 4,
            "the WAL bound {cap} ignores the memory limit {limit}"
        );
        deadline.step("deferring checkpoint");
        let scan = HeldScan::start(&runtime, None);
        assert_eq!(
            runtime
                .checkpoint_deferring_read_collections()
                .map(|deferred| deferred.expect("deferral available"))
                .expect("checkpoint"),
            vec!["ratings".to_string()]
        );
        scan.release();
        // Up to just under the bound, with the deferral outstanding.
        deadline.step("fill the WAL");
        let mut rows = 0;
        while store.wal_bytes() < cap / 20 * 19 && rows < 1_000_000 {
            fill_side(&runtime, rows, 256);
            rows += 256;
        }
        assert!(
            store.checkpoint_deferral_stats().retained_wal_bytes > 0
                && store.wal_bytes() >= cap / 20 * 19,
            "the WAL was cut before it reached its bound: {} of {cap}",
            store.wal_bytes()
        );
        std::fs::write(directory.join("rows"), rows.to_string()).expect("rows");
        kill_now();
    }
    let deadline = Deadline::new("WAL bound", Duration::from_secs(900));
    let directory = tempfile::tempdir().expect("temporary store");
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "storage::unified::store::checkpoint_delta::reader_deferral_tests::the_wal_kept_for_a_long_read_recovers_under_the_memory_limit",
            "--nocapture",
        ])
        .env(CHILD, directory.path())
        .output()
        .expect("child");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(libc::SIGKILL),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: u64 = std::fs::read_to_string(directory.path().join("rows"))
        .expect("rows")
        .parse()
        .expect("rows");
    deadline.step("recover under the memory limit");
    let path = directory.path().join("store.rdb");
    let runtime = open(&path);
    assert_eq!(state(&runtime), expected(0));
    assert_side_holds(&runtime, rows, "recovered under the memory limit");
    // Past the bound a checkpoint still leaves the table to its reader.
    deadline.step("past the bound");
    let store = runtime.db().store();
    let cap = store.reader_deferral_wal_bytes_max();
    let mut next = rows;
    while store.wal_bytes() < cap {
        fill_side(&runtime, next, 256);
        next += 256;
    }
    runtime
        .execute_query("UPDATE ratings SET score = score + 1 WHERE id < 10")
        .expect("change ratings");
    let scan = HeldScan::start(&runtime, None);
    let deferring = || {
        runtime
            .checkpoint_deferring_read_collections()
            .map(|deferred| deferred.expect("deferral available"))
            .expect("checkpoint past the bound")
    };
    assert_eq!(deferring(), vec!["ratings".to_string()]);
    assert!(store.checkpoint_deferral_stats().retained_wal_bytes >= cap);
    scan.release();
    assert!(deferring().is_empty(), "deferred without a reader");
    let stats = store.checkpoint_deferral_stats();
    assert_eq!(stats.retained_wal_bytes, 0, "{stats:?}");
    assert_side_holds(&runtime, next, "past the bound");
    assert_eq!(state(&runtime), expected_with_first_ten_bumped());
    drop(store);
    drop(runtime);
    let reopened = open(&path);
    assert_side_holds(&reopened, next, "reopened");
    assert_eq!(state(&reopened), expected_with_first_ten_bumped());
}

/// `side` holds exactly the rows `fill_side` wrote, ids `0..rows`, each with
/// its full payload.
fn assert_side_holds(runtime: &RedDBRuntime, rows: u64, context: &str) {
    let payload = "x".repeat(1_000);
    let records = runtime
        .execute_query("SELECT id, score, payload FROM side ORDER BY id")
        .expect("scan side")
        .result
        .records;
    assert_eq!(records.len() as u64, rows, "{context}: rows of side");
    for (expected, row) in records.iter().enumerate() {
        assert_eq!(integer(row.get("id")), expected as i64, "{context}: id");
        assert_eq!(
            integer(row.get("score")),
            1,
            "{context}: score of {expected}"
        );
        match row.get("payload") {
            Some(reddb_types::Value::Text(text)) if **text == *payload => {}
            other => panic!(
                "{context}: payload of {expected}: {:?}",
                other.map(|v| v.display_string().len())
            ),
        }
    }
}

/// `expected(0)` with the score of ids 0..10 raised by one.
fn expected_with_first_ten_bumped() -> (u64, u64) {
    let (rows, sum) = expected(0);
    (rows, sum + 10)
}

/// Each checkpoint validates the WAL's ownership journal before it may cut
/// the WAL. Reading the whole WAL for it held the writers longer the more WAL
/// a deferral kept. Run with `--ignored --nocapture` to see the stall at about
/// 10 and 200 MiB of kept WAL, with the incremental validation and with a
/// full one.
#[test]
#[ignore = "measurement: writes about 200 MiB"]
fn measure_the_write_stall_with_200_mib_of_kept_wal() {
    let _deadline = Deadline::new("200 MiB measurement", Duration::from_secs(3_000));
    let directory = tempfile::tempdir().expect("temporary store");
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("big.rdb"))
            .with_memory_budget(4 * 1024 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("runtime");
    runtime.stop_background_tasks_for_test();
    prepare(&runtime);
    let store = runtime.db().store();
    eprintln!("WAL bound {}", store.reader_deferral_wal_bytes_max());
    let _scan = HeldScan::start(&runtime, None);
    let mut rows = 0;
    let mut measure = |label: &str, full: bool| {
        if full {
            store
                .commit
                .as_ref()
                .expect("WAL")
                .forget_ownership_validation_for_test();
        }
        let writers = Writers::start(&runtime, 10_000_000 + rows);
        let started = Instant::now();
        let deferred = runtime
            .checkpoint_deferring_read_collections()
            .map(|deferred| deferred.expect("deferral available"))
            .expect("checkpoint");
        let took = started.elapsed();
        let (written, longest) = writers.stop();
        rows += written + 10;
        eprintln!(
            "{label}: WAL {} MiB, checkpoint {took:?}, longest statement wait {longest:?}, deferred {deferred:?}",
            store.wal_bytes() / (1024 * 1024)
        );
    };
    let mut filled = 0;
    for (target, label) in [(10u64, "10 MiB"), (200, "200 MiB")] {
        while store.wal_bytes() < target * 1024 * 1024 {
            fill_side(&runtime, filled, 1_024);
            filled += 1_024;
        }
        measure(&format!("{label}, incremental"), false);
        measure(&format!("{label}, incremental again"), false);
        measure(&format!("{label}, full read"), true);
    }
}

/// A table of `2 * MAINTENANCE_PACED_FROM_ROWS + 500` rows and an empty one,
/// published by a checkpoint.
fn wide_store(directory: &Path) -> RedDBRuntime {
    use crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS;
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.join("wide.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("runtime");
    runtime.stop_background_tasks_for_test();
    for table in ["wide", "other"] {
        runtime
            .execute_query(&format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER)"
            ))
            .expect("create");
    }
    let rows = 2 * MAINTENANCE_PACED_FROM_ROWS as usize + 500;
    for start in (0..rows).step_by(500) {
        let values = (start..(start + 500).min(rows))
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!("INSERT INTO wide (id, grp) VALUES {values}"))
            .expect("load");
    }
    runtime.checkpoint().expect("baseline");
    runtime
}

/// A checkpoint by volume deferred a table a lazy cursor pinned, and was
/// asked for again before every later statement: 40 statements took 40
/// checkpoints and 40 deferrals. A deferred table is not the reason for one
/// again for a while.
#[test]
fn a_cursor_pinning_a_table_does_not_make_every_statement_checkpoint() {
    let _deadline = Deadline::new("volume backoff", Duration::from_secs(300));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = wide_store(directory.path());
    let checkpoints = || runtime.checkpoints_completed_for_test();
    let deferrals = || {
        runtime
            .db()
            .store()
            .checkpoint_deferral_stats()
            .deferrals_total
    };
    let manager = runtime.db().store().get_collection("wide").expect("wide");
    let mut cursor = manager
        .try_paged_physical_cursor()
        .expect("cursor")
        .expect("paged cursor");
    assert!(cursor.next().is_some());
    assert_eq!(
        runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 2100")
            .expect("update")
            .affected_rows,
        2_100
    );
    let (checkpoints_before, deferrals_before) = (checkpoints(), deferrals());
    for id in 0..40 {
        std::thread::sleep(Duration::from_millis(10));
        runtime
            .execute_query(&format!("INSERT INTO other (id, grp) VALUES ({id}, 0)"))
            .expect("insert");
    }
    let (taken, deferred) = (
        checkpoints() - checkpoints_before,
        deferrals() - deferrals_before,
    );
    drop(cursor);
    assert!(taken <= 2, "40 statements took {taken} checkpoints");
    assert!(
        deferred <= 1,
        "40 statements deferred the table {deferred} times"
    );
    // The cursor is gone: the table is published as usual.
    runtime.checkpoint().expect("checkpoint");
    assert!(runtime
        .db()
        .store()
        .checkpoint_deferred_collections()
        .is_empty());
}

/// A read of one table that lasts longer than the writers of another need. The
/// changes of the other make a checkpoint by volume due, and it finds the table
/// that is read changed too. No writer may wait until the read ends.
fn writers_end_before_a_long_read(name: &'static str, wal_bytes_max: u64) {
    const READ: Duration = Duration::from_secs(60);
    let deadline = Deadline::new(name, Duration::from_secs(300));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = wide_store(directory.path());
    let rows = crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS as usize + 4_000;
    for start in (0..rows).step_by(500) {
        let values = (start..(start + 500).min(rows))
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!("INSERT INTO other (id, grp) VALUES {values}"))
            .expect("load");
    }
    runtime.checkpoint().expect("baseline of the other table");
    set_reader_deferral_wal_bytes_max_for_test(wal_bytes_max);
    let deferrals = || {
        runtime
            .db()
            .store()
            .checkpoint_deferral_stats()
            .deferrals_total
    };
    let scan = HeldScan::start_on(&runtime, "wide", Some(READ));
    let started = Instant::now();
    deadline.step("write beside the read");
    assert_eq!(
        runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 2100")
            .expect("update")
            .affected_rows,
        2_100
    );
    let mut longest = Duration::ZERO;
    let mut changed = 0;
    while changed < rows && deferrals() == 0 {
        std::thread::sleep(Duration::from_millis(10));
        let statement = Instant::now();
        let end = (changed + 500).min(rows);
        runtime
            .execute_query(&format!(
                "UPDATE other SET grp = 1 WHERE id >= {changed} AND id < {end}"
            ))
            .expect("update");
        changed = end;
        longest = longest.max(statement.elapsed());
    }
    let still_read = !scan.thread.is_finished();
    eprintln!(
        "{name}: the writers ended after {:?}, {changed} rows, longest statement {longest:?}, {} deferrals",
        started.elapsed(),
        deferrals()
    );
    assert!(still_read, "the writers waited until the read ended");
    assert_eq!(deferrals(), 1, "no checkpoint came due beside the read");
    assert!(longest < Duration::from_secs(10), "{longest:?}");
    scan.release();
    deadline.step("checkpoint after the read");
    runtime
        .checkpoint_deferring_read_collections()
        .map(|deferred| deferred.expect("deferral available"))
        .expect("checkpoint after the read");
    set_reader_deferral_wal_bytes_max_for_test(0);
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(stats.deferred_collections, 0);
    assert_eq!(stats.retained_wal_bytes, 0, "the WAL was not cut");
    drop(runtime);
    deadline.step("reopen");
    let reopened = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("wide.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("reopen");
    assert_eq!(
        scalar(&reopened, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
        2_100
    );
    assert_eq!(
        scalar(&reopened, "SELECT COUNT(*) AS n FROM other WHERE grp = 1"),
        changed as u64
    );
}

#[test]
fn writers_do_not_wait_for_a_long_read() {
    writers_end_before_a_long_read("writers_do_not_wait_for_a_long_read", 0);
}

/// The same with the WAL past the size kept for deferrals.
#[test]
fn writers_do_not_wait_for_a_long_read_with_a_long_log() {
    writers_end_before_a_long_read("writers_do_not_wait_for_a_long_read_with_a_long_log", 1);
}

/// The checkpoint's own staged copy of a table, gone stale because a writer
/// kept writing, held the table's base and was taken for a reader: the
/// flagged checkpoint copied the table and then left it unpublished with the
/// WAL uncut, every time. With no reader, it must publish and cut.
#[test]
fn a_stale_staged_copy_is_not_taken_for_a_reader() {
    let _deadline = Deadline::new("stale staged copy", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = Arc::new(wide_store(directory.path()));
    // More changed rows than a delta takes: the next checkpoint copies.
    assert_eq!(
        runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 6000")
            .expect("update")
            .affected_rows,
        6_000
    );
    let mut written = 0;
    for round in 0..2u64 {
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let runtime = Arc::clone(&runtime);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut id = 10_000_000 + round * 1_000_000;
                let first = id;
                while !stop.load(Ordering::Relaxed) {
                    runtime
                        .execute_query(&format!("INSERT INTO wide (id, grp) VALUES ({id}, 7)"))
                        .expect("concurrent insert");
                    id += 1;
                    std::thread::sleep(Duration::from_millis(2));
                }
                id - first
            })
        };
        std::thread::sleep(Duration::from_millis(50));
        let deferred = runtime
            .checkpoint_deferring_read_collections()
            .expect("checkpoint")
            .expect("deferral available");
        stop.store(true, Ordering::Relaxed);
        written += writer.join().expect("writer");
        assert!(
            deferred.is_empty(),
            "round {round}: deferred {deferred:?} with no reader"
        );
        assert_eq!(
            runtime
                .db()
                .store()
                .checkpoint_deferral_stats()
                .retained_wal_bytes,
            0,
            "round {round}: the WAL was not cut"
        );
    }
    let total = 2 * crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS + 500 + written;
    assert_eq!(scalar(&runtime, "SELECT COUNT(*) AS n FROM wide"), total);
    assert_eq!(
        scalar(&runtime, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
        6_000
    );
}

/// A reader that arrives between the copy of a table and the installation of
/// the copy as its base used to hold the writers until it ended. A checkpoint
/// that may defer holds the base's lock from the copy to the installation, so
/// no reader arrives in between, and finishes within its bounded waits.
#[test]
fn a_reader_arriving_during_a_copy_does_not_hold_the_writers() {
    let _deadline = Deadline::new("reader during copy", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = Arc::new(wide_store(directory.path()));
    assert_eq!(
        runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 6000")
            .expect("update")
            .affected_rows,
        6_000
    );
    // Scans of `wide` back to back from another thread, each a fresh reader.
    let stop = Arc::new(AtomicBool::new(false));
    let scanner = {
        let runtime = Arc::clone(&runtime);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut scans = 0u64;
            while !stop.load(Ordering::Relaxed) {
                runtime
                    .execute_query("SELECT COUNT(*) AS n FROM wide WHERE grp = 0")
                    .expect("scan");
                scans += 1;
            }
            scans
        })
    };
    // And a writer, whose longest wait is what a checkpoint costs it.
    let writer = {
        let runtime = Arc::clone(&runtime);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut longest = Duration::ZERO;
            let mut id = 0;
            while !stop.load(Ordering::Relaxed) {
                let started = Instant::now();
                runtime
                    .execute_query(&format!("INSERT INTO other (id, grp) VALUES ({id}, 0)"))
                    .expect("insert");
                longest = longest.max(started.elapsed());
                id += 1;
                std::thread::sleep(Duration::from_millis(5));
            }
            longest
        })
    };
    std::thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint")
        .expect("deferral available");
    let took = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let scans = scanner.join().expect("scanner");
    let longest = writer.join().expect("writer");
    eprintln!(
        "checkpoint {took:?} with {scans} scans, deferred {deferred:?}, longest write {longest:?}"
    );
    // The checkpoint waits for scans and may stage a copy without holding
    // writers. With them held it copies the table (a delta cannot take this
    // many changes, reader or not) and waits for a reader no longer than its
    // bound: a write never waits longer than the checkpoint.
    assert!(
        longest < took + Duration::from_secs(1),
        "a write waited {longest:?}, longer than the {took:?} checkpoint"
    );
    // Published or deferred, the store holds every row.
    assert_eq!(
        scalar(&runtime, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
        6_000
    );
    runtime.checkpoint().expect("explicit");
    assert!(runtime
        .db()
        .store()
        .checkpoint_deferred_collections()
        .is_empty());
}

#[test]
fn volume_checkpoint_deferral_is_on_unless_turned_off() {
    use crate::storage::unified::store::volume_deferral_setting;
    assert!(volume_deferral_setting(None));
    assert!(!volume_deferral_setting(Some("false")));
    assert!(!volume_deferral_setting(Some(" OFF ")));
    assert!(volume_deferral_setting(Some("")));
    assert!(volume_deferral_setting(Some("true")));
    assert!(volume_deferral_setting(Some(" ON ")));
}

/// A table published for the first time while a scan held it: its base could
/// not be installed, and the checkpoint left it without one, its key and
/// secondary indexes published. The next checkpoint applied a delta to the
/// data tree alone and installed the base with the old indexes: rows found by
/// a scan were not found by key or by score, even after a reopen.
#[test]
fn a_first_base_left_uninstalled_then_a_delta_keeps_every_index() {
    let _deadline = Deadline::new("first base left uninstalled", Duration::from_secs(300));
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("fresh.rdb");
    let runtime = open(&path);
    runtime
        .execute_query("CREATE TABLE fresh (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)")
        .expect("create");
    runtime
        .execute_query("CREATE INDEX fresh_score ON fresh (score)")
        .expect("index");
    let insert = |runtime: &RedDBRuntime, ids: std::ops::Range<u64>, score: Option<u64>| {
        let values = ids
            .map(|id| format!("({id}, {}, 'p-{id}')", score.unwrap_or(id % 7)))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO fresh (id, score, payload) VALUES {values}"
            ))
            .expect("insert");
    };
    for start in (0..2_000).step_by(500) {
        insert(&runtime, start..start + 500, None);
    }
    let tables = vec!["fresh".to_string()];
    let scan = HeldScan::start_resident(&runtime, "fresh", Duration::from_secs(120));
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint")
        .expect("deferral available");
    scan.release();
    assert!(
        deferred.is_empty(),
        "a table never published was deferred: {deferred:?}"
    );
    check_invariants(
        &runtime,
        &tables,
        "after the first publication under a scan",
    );
    // The delta of the reproduction: ten new rows of score 9, one row moved.
    insert(&runtime, 2_000..2_010, Some(9));
    runtime
        .execute_query("UPDATE fresh SET score = 100 WHERE id = 5")
        .expect("update");
    runtime.checkpoint().expect("plain checkpoint");
    check_invariants(&runtime, &tables, "after the next checkpoint");
    for (sql, rows) in [
        ("SELECT id FROM fresh WHERE id = 5", 1),
        ("SELECT id FROM fresh WHERE id = 2005", 1),
        ("SELECT id FROM fresh WHERE id = 2009", 1),
        ("SELECT id FROM fresh WHERE score = 100", 1),
        ("SELECT id FROM fresh WHERE score = 9", 10),
    ] {
        assert_eq!(
            runtime.execute_query(sql).expect(sql).result.records.len(),
            rows,
            "{sql}"
        );
    }
    drop(runtime);
    let reopened = open(&path);
    check_invariants(&reopened, &tables, "after a reopen");
    assert_eq!(scalar(&reopened, "SELECT COUNT(*) AS n FROM fresh"), 2_010);
}

/// Readers of a table while a checkpoint that may defer copies it: the base
/// is locked from the end of the copies to the installation (index rebuild
/// and publication included), so scans and cursors of that table wait for
/// that stretch; lookups by key wait for the whole checkpoint, as they always
/// did (the published trees are locked for writing throughout). Nothing may
/// deadlock, every read returns the right answer, and the indexes agree after.
#[test]
fn readers_of_a_table_while_it_is_copied_and_installed() {
    let deadline = Deadline::new("readers during a reserved copy", Duration::from_secs(600));
    deadline.step("build wide store");
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = Arc::new(wide_store(directory.path()));
    deadline.step("update wide rows");
    assert_eq!(
        runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 6000")
            .expect("update")
            .affected_rows,
        6_000
    );
    let stop = Arc::new(AtomicBool::new(false));
    let (ready, started_workers) = mpsc::channel();
    let spawn = |work: Box<dyn Fn(&RedDBRuntime) + Send>, pause: Duration| {
        let runtime = Arc::clone(&runtime);
        let stop = Arc::clone(&stop);
        let mut ready = Some(ready.clone());
        std::thread::spawn(move || {
            let (mut longest, mut done) = (Duration::ZERO, 0u64);
            while !stop.load(Ordering::Relaxed) {
                let started = Instant::now();
                work(&runtime);
                longest = longest.max(started.elapsed());
                done += 1;
                if let Some(tx) = ready.take() {
                    tx.send(()).expect("report first operation");
                }
                std::thread::sleep(pause);
            }
            (longest, done)
        })
    };
    let scans = spawn(
        Box::new(|runtime| {
            assert_eq!(
                scalar(runtime, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
                6_000
            );
        }),
        Duration::from_millis(20),
    );
    let lookups = spawn(
        Box::new(|runtime| {
            let found = runtime
                .execute_query("SELECT grp FROM wide WHERE id = 30001")
                .expect("lookup")
                .result
                .records
                .len();
            assert_eq!(found, 1);
        }),
        Duration::from_millis(5),
    );
    let cursors = spawn(
        Box::new(|runtime| {
            let manager = runtime.db().store().get_collection("wide").expect("wide");
            if let Some(mut cursor) = manager.try_paged_physical_cursor().expect("cursor") {
                for _ in 0..100 {
                    if cursor.next().is_none() {
                        break;
                    }
                }
            }
        }),
        Duration::from_millis(10),
    );
    let writes = spawn(
        Box::new(|runtime| {
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            runtime
                .execute_query(&format!("INSERT INTO other (id, grp) VALUES ({id}, 0)"))
                .expect("insert");
        }),
        Duration::from_millis(5),
    );
    // A fixed head start can expire before the first query has even run.
    // Keep all four loops running while each completes its first operation.
    drop(ready);
    for count in 0..4 {
        deadline.step(format!("start concurrent workload ({count}/4 ready)"));
        started_workers.recv().expect("worker started");
    }
    deadline.step("copy and install with concurrent readers and writers");
    let started = Instant::now();
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint")
        .expect("deferral available");
    let took = started.elapsed();
    std::thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::Relaxed);
    let report = |name: &str, handle: std::thread::JoinHandle<(Duration, u64)>| {
        deadline.step(format!("join {name}"));
        let (longest, done) = handle.join().expect(name);
        eprintln!("  {name}: {done} done, longest {longest:?}");
        longest
    };
    eprintln!("checkpoint {took:?}, deferred {deferred:?}");
    let longest_scan = report("scans", scans);
    report("lookups", lookups);
    report("cursors", cursors);
    let longest_write = report("writes", writes);
    assert!(
        longest_scan <= took + Duration::from_secs(2),
        "a scan waited {longest_scan:?}"
    );
    assert!(
        longest_write < took + Duration::from_secs(2),
        "a write waited {longest_write:?}"
    );
    deadline.step("verify both tables after publication");
    check_invariants_on(
        &runtime,
        &["wide".to_string(), "other".to_string()],
        "grp",
        false,
        "after the copy",
    );
}

/// A reader that holds one table and then reads another, while a checkpoint
/// copies both: the checkpoint has locked the second table's base for its
/// installation, and the first table cannot be deferred (nothing of it was
/// published since the store opened), so its copy is installed whatever it
/// waits for. Waiting for that reader with the second base locked would be a
/// cycle; the checkpoint installs every copy with no base locked instead.
#[test]
fn a_reader_of_two_tables_does_not_deadlock_a_copy_that_cannot_be_deferred() {
    let _deadline = Deadline::new("reader of two tables", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = wide_store(directory.path());
    let rows = 2 * crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS as usize + 500;
    // Copy the same rows in one statement, before starting the concurrent reader.
    let copied = runtime
        .execute_query("INSERT INTO other (id, grp) SELECT id, grp FROM wide")
        .expect("load other");
    assert_eq!(copied.affected_rows, rows as u64);
    runtime.checkpoint().expect("other on disk");
    // More changes than a delta takes: both tables are copied.
    for table in ["wide", "other"] {
        runtime
            .execute_query(&format!("UPDATE {table} SET grp = 1 WHERE id < 6000"))
            .expect("update");
    }
    runtime
        .db()
        .store()
        .forget_checkpoint_version_for_test("other");
    let wide = runtime.db().store().get_collection("wide").expect("wide");
    let other = runtime.db().store().get_collection("other").expect("other");
    assert!(wide.has_backing() && other.has_backing());
    let mut resident = std::collections::HashSet::new();
    other.for_each_entity(|entity| {
        resident.insert(entity.id);
        true
    });
    let (go, go_rx) = mpsc::channel::<()>();
    let (entered, entered_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut waited = None;
        other
            .try_for_each_entity(usize::MAX, |entity| {
                // Stop on a base row (a resident one is visited under a
                // segment lock the writers of the checkpoint wait for).
                if resident.contains(&entity.id) {
                    return true;
                }
                let _ = entered.send(());
                let _ = go_rx.recv_timeout(Duration::from_secs(120));
                // Past the bounded wait for `other`'s base: `wide`'s base is
                // locked for its installation by now.
                std::thread::sleep(Duration::from_millis(300));
                let started = Instant::now();
                wide.try_for_each_entity(usize::MAX, |_| false)
                    .expect("read wide");
                waited = Some(started.elapsed());
                false
            })
            .expect("read other");
        waited.expect("the reader read wide")
    });
    entered_rx.recv().expect("the reader holds other");
    set_checkpoint_hook(move || {
        let _ = go.send(());
    });
    let started = Instant::now();
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint")
        .expect("deferral available");
    let took = started.elapsed();
    let waited = reader.join().expect("reader");
    eprintln!("checkpoint {took:?}, deferred {deferred:?}, reader waited for wide {waited:?}");
    // With `wide`'s base kept locked, the reader waits for the rest of the
    // checkpoint (7.5 s in a debug build) if `wide` is installed first, and
    // forever (this test's deadline) if `other` is.
    assert!(
        waited < Duration::from_secs(2),
        "the reader of other waited {waited:?} for wide's base"
    );
    assert!(
        !deferred.contains(&"other".to_string()),
        "other cannot be deferred: {deferred:?}"
    );
    assert_eq!(
        scalar(&runtime, "SELECT COUNT(*) AS n FROM other WHERE grp = 1"),
        6_000
    );
    assert_eq!(
        scalar(&runtime, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
        6_000
    );
    check_invariants_on(
        &runtime,
        &["wide".to_string(), "other".to_string()],
        "grp",
        false,
        "after the checkpoint",
    );
}

thread_local! {
    static READER_WAITS: std::cell::RefCell<Option<Vec<(super::ReaderWaits, Duration)>>> =
        const { std::cell::RefCell::new(None) };
}

pub(super) fn record_reader_wait(budget: super::ReaderWaits, wait: Duration) {
    READER_WAITS.with_borrow_mut(|trace| {
        if let Some(waits) = trace {
            waits.push((budget, wait));
        }
    });
}

/// Once deferral is due, each wait for a reader with the writers held is a
/// second; one per held table took a checkpoint with many held tables past
/// the 30 s an HTTP handler has. All of them come out of one budget, and the
/// tables still held once it is spent are deferred without waiting.
///
/// Discard each table's mutation history after a real update, so its delta
/// gives up before waiting and the copy must wait for the base reader. This
/// exercises the same cutoff as journal overflow without a bulk load.
#[test]
fn a_due_checkpoint_waits_for_many_held_tables_within_one_budget() {
    const TABLES: usize = 6;
    const CHANGED: u64 = 32;
    let _deadline = Deadline::new("due budget", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    // Room for every change before the first deferring checkpoint: a
    // checkpoint by write volume in between would publish some tables.
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("held.rdb"))
            .with_memory_budget(1024 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("open runtime");
    runtime.stop_background_tasks_for_test();
    let runtime = runtime;
    let tables: Vec<String> = (0..TABLES).map(|table| format!("held{table}")).collect();
    for table in &tables {
        runtime
            .execute_query(&format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)"
            ))
            .expect("create table");
        // Leave unchanged rows on disk for the reader to hold.
        load(&runtime, table, 0, CHANGED * 2);
    }
    runtime.checkpoint().expect("baseline checkpoint");
    let change = |round: u64| {
        for table in &tables {
            runtime
                .execute_query(&format!(
                    "UPDATE {table} SET score = score + 1 WHERE id < {}",
                    if round == 0 { CHANGED } else { 10 + round }
                ))
                .expect("change rows");
        }
    };
    change(0);
    let store = runtime.db().store();
    for table in &tables {
        let manager = store.get_collection(table).expect("held table");
        let before = store.checkpoint_versions.read()[table].segments.clone();
        manager.compact_resident_tombstones(true);
        assert!(
            manager.checkpoint_mutations_since(&before).is_none(),
            "{table} must require a copy instead of a sparse delta"
        );
    }
    let scans: Vec<HeldScan> = tables
        .iter()
        .map(|table| HeldScan::start_locked(&runtime, table))
        .collect();
    // Three checkpoints that leave the WAL uncut make the next one due. They
    // wait half a second in all for readers; the rest of their time is the
    // checkpoint's own work, which the due one does as well.
    let mut work = Duration::ZERO;
    for round in 1..=3 {
        let started = Instant::now();
        let deferred = runtime
            .checkpoint_deferring_read_collections()
            .expect("deferring checkpoint")
            .expect("deferral available");
        eprintln!(
            "round {round}: {:?}, deferred {deferred:?}",
            started.elapsed()
        );
        work = work.max(started.elapsed());
        assert_eq!(deferred.len(), TABLES, "round {round}: {deferred:?}");
        change(round);
    }
    assert!(runtime.db().store().deferral_due(), "deferral must be due");
    READER_WAITS.set(Some(Vec::new()));
    let started = Instant::now();
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .expect("due checkpoint")
        .expect("deferral available");
    let took = started.elapsed();
    eprintln!("due checkpoint: {took:?}, deferred {deferred:?}");
    assert_eq!(deferred.len(), TABLES, "{deferred:?}");
    // Check the actual deadline shared by the six tables even when the host
    // suspends this process in the middle of the checkpoint.
    let waits = READER_WAITS.take().unwrap();
    assert!(waits.len() >= TABLES, "{waits:?}");
    let deadline = waits[0].0.until;
    let total = Duration::from_secs(1);
    assert!((started + total..=started + took + total).contains(&deadline));
    let mut remaining = Duration::from_secs(1);
    for (budget, wait) in waits {
        assert_eq!(budget.until, deadline);
        assert_eq!(budget.step, Duration::from_secs(1));
        assert!(wait <= remaining);
        remaining = wait;
    }
    assert_eq!(remaining, Duration::ZERO);
    if std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some() {
        assert!(
            took < work + Duration::from_millis(1_800),
            "the due checkpoint took {took:?} with {TABLES} held tables, the earlier ones {work:?}"
        );
    }
    for scan in scans {
        scan.release();
    }
    runtime.checkpoint().expect("explicit checkpoint");
    for table in &tables {
        assert_eq!(
            scalar(&runtime, &format!("SELECT COUNT(*) AS n FROM {table}")),
            CHANGED * 2,
            "{table} must retain both changed and untouched rows"
        );
        assert_eq!(
            scalar(
                &runtime,
                &format!("SELECT score AS n FROM {table} WHERE id = 0")
            ),
            4,
            "{table} must retain all four updates"
        );
    }
    check_invariants(&runtime, &tables, "after the explicit checkpoint");
}

/// Without bounded residency a collection has no base for a scan to hold,
/// but a reader of its published data tree keeps a delta out all the same,
/// and a checkpoint that may defer leaves the collection where the previous
/// one published it. The WAL it keeps recovers every change after a crash.
#[cfg(target_os = "linux")]
#[test]
fn an_unbounded_store_defers_a_table_whose_data_tree_a_reader_holds() {
    // On the 8 MiB stack the server gives its threads: opening this store
    // in a debug build takes about as much as a test thread's 2 MiB, and
    // overflowed it in CI.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(unbounded_deferral)
        .expect("test thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

#[cfg(target_os = "linux")]
fn unbounded_deferral() {
    const CHILD: &str = "REDDB_TEST_UNBOUNDED_DEFERRAL_DIR";
    let tables = vec!["t".to_string()];
    if let Some(directory) = std::env::var_os(CHILD) {
        let _deadline = Deadline::new("unbounded deferral child", Duration::from_secs(300));
        let runtime = open_profile(&Path::new(&directory).join("store.rdb"), Profile::Unbounded);
        runtime
            .execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)")
            .expect("create table");
        runtime
            .execute_query("CREATE INDEX t_score ON t (score)")
            .expect("create index");
        load(&runtime, "t", 0, 2_000);
        runtime.checkpoint().expect("baseline checkpoint");
        runtime
            .execute_query("UPDATE t SET score = score + 100 WHERE id < 50")
            .expect("change rows");
        let store = runtime.db().store();
        let pinned = store
            .btree_indices
            .read()
            .get("t")
            .cloned()
            .expect("published data tree");
        let deferred = runtime
            .checkpoint_deferring_read_collections()
            .expect("deferring checkpoint")
            .expect("deferral available");
        assert_eq!(deferred, vec!["t".to_string()]);
        check_invariants(&runtime, &tables, "unbounded, deferred");
        // Changes after the deferral, then a crash with the WAL uncut.
        load(&runtime, "t", 2_000, 2_100);
        runtime
            .execute_query("UPDATE t SET score = 50 WHERE id >= 100 AND id < 110")
            .expect("change after the deferral");
        drop(pinned);
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
        unreachable!("killed");
    }
    let _deadline = Deadline::new("unbounded deferral", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "storage::unified::store::checkpoint_delta::reader_deferral_tests::an_unbounded_store_defers_a_table_whose_data_tree_a_reader_holds",
            "--nocapture",
        ])
        .env(CHILD, directory.path())
        .output()
        .expect("child");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(libc::SIGKILL),
        "child: {:?}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let path = directory.path().join("store.rdb");
    let expect = |runtime: &RedDBRuntime, context: &str| {
        assert_eq!(
            scalar(runtime, "SELECT COUNT(*) AS n FROM t"),
            2_100,
            "{context}"
        );
        assert_eq!(
            scalar(runtime, "SELECT COUNT(*) AS n FROM t WHERE score >= 100"),
            50,
            "{context}"
        );
        assert_eq!(
            scalar(runtime, "SELECT COUNT(*) AS n FROM t WHERE score = 50"),
            10,
            "{context}"
        );
        check_invariants(runtime, &tables, context);
    };
    let recovered = open_profile(&path, Profile::Unbounded);
    expect(&recovered, "unbounded, recovered");
    let deferred = recovered
        .checkpoint_deferring_read_collections()
        .expect("checkpoint after recovery")
        .expect("deferral available");
    assert!(deferred.is_empty(), "{deferred:?}");
    expect(&recovered, "unbounded, published after recovery");
    drop(recovered);
    let reopened = open_profile(&path, Profile::Unbounded);
    expect(&reopened, "unbounded, reopened");
}

/// A read of all of `ratings` as of the moment it starts. It stops on its first
/// base row until released, then goes on slowly.
#[cfg(target_os = "linux")]
struct LongRead {
    release: mpsc::Sender<()>,
    thread: std::thread::JoinHandle<Vec<(i64, i64)>>,
}

#[cfg(target_os = "linux")]
impl LongRead {
    fn start(runtime: &RedDBRuntime) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection("ratings")
            .expect("ratings");
        assert!(manager.has_backing(), "the table must be read from disk");
        // Not on a row in memory: see `HeldScan::start_on`.
        let mut resident = std::collections::HashSet::new();
        manager.for_each_entity(|entity| {
            resident.insert(entity.id);
            true
        });
        let (snapshot, retention) = runtime.snapshot_manager().fresh_retained_snapshot();
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            // The cleanup keeps every version this read may still need.
            let _retention = retention;
            let schema = manager.column_schema();
            let position = |name: &str| {
                schema
                    .as_deref()
                    .and_then(|columns| columns.iter().position(|column| column == name))
                    .expect("column")
            };
            let (id_at, score_at) = (position("id"), position("score"));
            let mut rows = Vec::new();
            let mut stopped = false;
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if !resident.contains(&entity.id) {
                        if !stopped {
                            stopped = true;
                            entered.send(()).expect("the test waits for the read");
                            // A cleanup or a save that waits for the read
                            // would otherwise wait for good.
                            assert_ne!(
                                release_rx.recv_timeout(Duration::from_secs(120)),
                                Err(mpsc::RecvTimeoutError::Timeout),
                                "something waited for the read"
                            );
                        } else if rows.len() % 256 == 0 {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                    if snapshot.sees(entity.xmin, entity.xmax) {
                        let row = entity.data.as_row().expect("table row");
                        let value = |name: &str, at: usize| {
                            integer(row.get_field(name).or_else(|| row.columns.get(at)))
                        };
                        rows.push((value("id", id_at), value("score", score_at)));
                    }
                    true
                })
                .expect("long read");
            rows.sort_unstable();
            rows
        });
        entered_rx.recv().expect("the read began");
        Self { release, thread }
    }

    fn release(&self) {
        self.release.send(()).expect("the read is stopped");
    }

    fn finish(self) -> Vec<(i64, i64)> {
        self.thread.join().expect("long read")
    }
}

/// The rows of `ratings` as `LongRead` returns them.
#[cfg(target_os = "linux")]
fn ratings_of(model: &Model) -> Vec<(i64, i64)> {
    model["ratings"]
        .iter()
        .map(|(id, (score, _))| (*id, *score))
        .collect()
}

/// A long read, the cleanup of old row versions and saves, all at once. The
/// read must return the table as it was when the read began. Then the process
/// is killed: after the read, or inside a save that runs beside another read.
#[cfg(target_os = "linux")]
fn long_read_beside_cleanup_and_saves(directory: &Path, stage: &str, deadline: &Deadline) {
    const READ_ROWS: i64 = 20_000;
    let runtime = open(&directory.join("store.rdb"));
    let mut scenario = Scenario {
        runtime: &runtime,
        model: Model::new(),
    };
    scenario.create("ratings");
    scenario.create("side");
    scenario.sql("CREATE INDEX ratings_score ON ratings (score)");
    scenario.insert("ratings", 0..READ_ROWS, |id| id % 7);
    scenario.insert("side", 0..500, |id| id % 5);
    // Old versions that a save has put into the base ...
    scenario.add_score("ratings", 8_000..8_200, 100);
    runtime.checkpoint().expect("baseline checkpoint");
    // ... and some that are only in memory, all ahead of where the read stops.
    // Their copies in the base still look like current rows.
    scenario.add_score("ratings", 12_000..12_400, 100);
    scenario.delete("ratings", 19_000..19_300);

    let manager = runtime
        .db()
        .store()
        .get_collection("ratings")
        .expect("ratings");
    // Runs the cleanup until only `rows` rows are left of the table.
    let clean_up_to = |rows: usize, what: &str| {
        let started = Instant::now();
        while manager.count() > rows && started.elapsed() < Duration::from_secs(60) {
            runtime.try_reclaim_history_burst_for_test();
        }
        assert_eq!(manager.count(), rows, "{what}");
    };

    deadline.step("the read begins");
    let at_the_start = ratings_of(&scenario.model);
    let live = at_the_start.len();
    assert!(
        manager.count() > live,
        "there must be something to clean up"
    );
    let read = LongRead::start(&runtime);
    deadline.step("cleanup beside the stopped read");
    clean_up_to(live, "versions from before the read");
    // Changes the read must not see. Their old versions must stay for it.
    scenario.add_score("ratings", 10_000..10_300, 1_000);
    scenario.delete("ratings", 5_000..5_200);
    scenario.insert("ratings", READ_ROWS..READ_ROWS + 100, |_| 3);
    let with_old_versions = live + 300 + 100;
    assert_eq!(manager.count(), with_old_versions);
    for _ in 0..4 {
        runtime.try_reclaim_history_burst_for_test();
    }
    assert_eq!(
        manager.count(),
        with_old_versions,
        "the cleanup took versions the read still needs"
    );
    deadline.step("saves beside the stopped read");
    for round in 0..2 {
        scenario.add_score("ratings", 15_000..15_050, 1_000);
        scenario.add_score("side", 0..100, 10 + round);
        runtime.checkpoint().expect("save beside the read");
    }

    deadline.step("cleanup and saves beside the running read");
    read.release();
    let mut rounds = 0;
    while rounds == 0 || !read.thread.is_finished() {
        scenario.add_score("ratings", 17_000..17_020, 1);
        runtime.try_reclaim_history_burst_for_test();
        runtime.checkpoint().expect("save beside the running read");
        rounds += 1;
    }
    let answer = read.finish();
    if answer != at_the_start {
        let first = answer
            .iter()
            .zip(&at_the_start)
            .position(|(found, expected)| found != expected);
        panic!(
            "the read returned {} rows, there were {} when it began; first difference at {first:?}: {:?} vs {:?}",
            answer.len(),
            at_the_start.len(),
            first.map(|index| answer[index]),
            first.map(|index| at_the_start[index]),
        );
    }
    verify(&runtime, &scenario.model, "after the read");

    deadline.step("the last changes and the kill");
    let point = match stage {
        "after" => {
            // The read is over: nothing keeps the old versions any more.
            clean_up_to(scenario.model["ratings"].len(), "all old versions");
            scenario.save(directory);
            kill_now();
        }
        "published" => "published",
        "cut" => "cut",
        other => panic!("unknown stage {other}"),
    };
    scenario.add_score("ratings", 1_000..1_100, 500);
    let _second_read = LongRead::start(&runtime);
    // Everything replaced before the second read goes beside it.
    clean_up_to(
        scenario.model["ratings"].len(),
        "versions from before the second read",
    );
    scenario.add_score("ratings", 1_050..1_150, 500);
    scenario.save(directory);
    arm_checkpoint_kill(Some(point));
    runtime.checkpoint().expect("save");
    panic!("the kill at {point} was not reached");
}

#[cfg(target_os = "linux")]
fn long_read_stage(test: &'static str, stage: &str) {
    const CHILD: &str = "REDDB_TEST_LONG_READ_DIR";
    if let Some(directory) = std::env::var_os(CHILD) {
        let deadline = Deadline::new("long read child", Duration::from_secs(400));
        long_read_beside_cleanup_and_saves(Path::new(&directory), stage, &deadline);
        return;
    }
    let deadline = Deadline::new(test, Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            &format!("storage::unified::store::checkpoint_delta::reader_deferral_tests::{test}"),
            "--nocapture",
        ])
        .env(CHILD, directory.path())
        .output()
        .expect("long read child");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(libc::SIGKILL),
        "{stage}: {:?}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let model = load_model(directory.path());
    let path = directory.path().join("store.rdb");
    let tables: Vec<String> = model.keys().cloned().collect();
    for start in ["recovered", "reopened"] {
        deadline.step(start);
        let context = format!("killed {stage}, {start}");
        let runtime = open(&path);
        let health = runtime.db().health();
        assert!(health.is_healthy(), "{context}: {:?}", health.issues);
        verify(&runtime, &model, &context);
        check_invariants(&runtime, &tables, &context);
        runtime.checkpoint().expect("checkpoint");
        verify(&runtime, &model, &format!("{context}, saved"));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_long_read_beside_cleanup_and_saves_then_a_kill() {
    long_read_stage("a_long_read_beside_cleanup_and_saves_then_a_kill", "after");
}

#[cfg(target_os = "linux")]
#[test]
fn a_kill_once_a_save_beside_a_long_read_is_published() {
    long_read_stage(
        "a_kill_once_a_save_beside_a_long_read_is_published",
        "published",
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_kill_once_a_save_beside_a_long_read_cut_the_wal() {
    long_read_stage("a_kill_once_a_save_beside_a_long_read_cut_the_wal", "cut");
}
