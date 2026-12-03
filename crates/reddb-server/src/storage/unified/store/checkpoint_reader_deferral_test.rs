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
    arm_checkpoint_kill, set_reader_deferral_wal_bytes_max_for_test, take_deferred_collections,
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
    runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint");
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
    runtime
        .checkpoint_deferring_read_collections()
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
        runtime
            .checkpoint_deferring_read_collections()
            .expect("checkpoint");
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
        .checkpoint_deferring_read_collections()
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
    runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint");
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
        keys.extend([-1, 1_000_000]);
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
        if context.contains("explicit") || !context.contains("stage Some") {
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

/// Where the child stops: `None` runs the whole scenario.
const KILL_STAGES: &[&str] = &[
    "first-deferral:collections",
    "first-deferral:published",
    "first-deferral:cut",
    "after-first-deferral",
    "second-deferral:published",
    "second-deferral:cut",
    "after-second-deferral",
    "explicit:collections",
    "explicit:published",
    "explicit:cut",
];

fn kill_now() -> ! {
    // SAFETY: sends a signal to this process; touches no memory.
    unsafe {
        libc::kill(libc::getpid(), libc::SIGKILL);
    }
    unreachable!("SIGKILL returned");
}

/// The scenario, run in a child process: `stage` names where it is killed.
/// `control` runs the same statements with strict checkpoints and no scans,
/// to tell a defect of deferral from one of the statements themselves.
fn deferral_scenario(directory: &Path, stage: Option<&str>, control: bool, deadline: &Deadline) {
    let runtime = open(&directory.join("store.rdb"));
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
        arm_checkpoint_kill(point);
        let deferred = if deferring && !control {
            scenario
                .runtime
                .checkpoint_deferring_read_collections()
                .expect("deferring checkpoint")
        } else {
            scenario.runtime.checkpoint().expect("checkpoint");
            Vec::new()
        };
        arm_checkpoint_kill(None);
        assert!(
            point.is_none(),
            "the kill at {name}:{point:?} was not reached"
        );
        deferred
    };
    let stop_after = |scenario: &Scenario, name: &str| {
        if stage == Some(name) {
            scenario.save(directory);
            kill_now();
        }
    };

    deadline.step("setup");
    // A table that will be deferred, with an index, and others beside it.
    scenario.create("ratings");
    scenario.insert("ratings", 0..ROWS as i64, |id| id % 7);
    scenario.sql("CREATE INDEX ratings_score ON ratings (score)");
    scenario.create("side");
    scenario.insert("side", 0..2_000, |id| id % 5);
    scenario.create("doomed");
    scenario.insert("doomed", 0..100, |id| id);
    checkpoint(&scenario, "baseline", false);

    deadline.step("changes before the first deferral");
    // Changes of every kind to the table a scan will hold, and to another
    // that the same checkpoint publishes; a transaction left open across it.
    scenario.add_score("ratings", 0..UPDATED as i64, 100);
    scenario.delete("ratings", 1_000..1_100);
    scenario.insert("ratings", ROWS as i64..ROWS as i64 + 50, |_| 3);
    scenario.add_score("side", 0..300, 1_000);
    scenario.delete("side", 1_500..1_600);
    {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        set_current_connection_id(901);
        scenario.sql("BEGIN");
        // Not in the model: uncommitted until after the first deferral.
        scenario.sql("UPDATE ratings SET score = score + 7000 WHERE id >= 5000 AND id < 5010");
        clear_current_connection_id();
    }
    deadline.step("hold a scan of ratings");
    let scan = (!control).then(|| HeldScan::start_on(&runtime, "ratings", None));
    let deferred = checkpoint(&scenario, "first-deferral", true);
    assert!(
        control || deferred == vec!["ratings".to_string()],
        "first deferral: {deferred:?}"
    );
    if let Some(scan) = scan {
        scan.release();
    }
    stop_after(&scenario, "after-first-deferral");

    deadline.step("between the deferrals");
    // Between the two deferrals: the transaction commits, the deferred table
    // changes again and has its schema and indexes changed, tables are
    // created, truncated and dropped, and another table gets an index.
    {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        set_current_connection_id(901);
        scenario.sql("COMMIT");
        clear_current_connection_id();
        scenario.add_score_model_only("ratings", 5_000..5_010, 7_000);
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

    deadline.step("hold scans of ratings and side");
    // Two tables held: the first deferred again, the second for the first time.
    let scans = (!control).then(|| {
        (
            HeldScan::start_on(&runtime, "ratings", None),
            HeldScan::start_on(&runtime, "side", None),
        )
    });
    let deferred = checkpoint(&scenario, "second-deferral", true);
    assert!(
        control || deferred == vec!["ratings".to_string(), "side".to_string()],
        "second deferral: {deferred:?}"
    );
    stop_after(&scenario, "after-second-deferral");

    deadline.step("changes before the explicit checkpoint");
    // More changes, then an operator's checkpoint while both scans still run.
    scenario.add_score("ratings", 4_000..4_010, 3);
    scenario.delete("side", 0..10);
    scenario.insert("fresh", 50..60, |id| id);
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
    scenario.save(directory);
}

impl Scenario<'_> {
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
    deferral_scenario(directory.path(), None, true, &deadline);
}

/// Kill the scenario at every stage, recover, compare everything, and do it
/// again after a checkpoint and a reopen.
#[cfg(target_os = "linux")]
#[test]
fn a_store_killed_around_deferring_checkpoints_recovers_every_committed_change() {
    const CHILD: &str = "REDDB_TEST_DEFERRAL_SCENARIO_DIR";
    const STAGE: &str = "REDDB_TEST_DEFERRAL_SCENARIO_STAGE";
    if let Some(directory) = std::env::var_os(CHILD) {
        let deadline = Deadline::new("deferral scenario child", Duration::from_secs(420));
        let stage = std::env::var(STAGE).ok().filter(|stage| !stage.is_empty());
        deferral_scenario(Path::new(&directory), stage.as_deref(), false, &deadline);
        std::process::exit(0);
    }
    let deadline = Deadline::new("deferral scenario", Duration::from_secs(3_000));
    let stages: Vec<Option<&str>> = std::iter::once(None)
        .chain(KILL_STAGES.iter().copied().map(Some))
        .collect();
    for stage in stages {
        deadline.step(format!("stage {stage:?}"));
        let directory = tempfile::tempdir().expect("temporary store");
        let mut child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "storage::unified::store::checkpoint_delta::reader_deferral_tests::a_store_killed_around_deferring_checkpoints_recovers_every_committed_change",
                "--nocapture",
            ])
            .env(CHILD, directory.path())
            .env(STAGE, stage.unwrap_or(""))
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("scenario child");
        let started = Instant::now();
        while child.try_wait().expect("child status").is_none() {
            if started.elapsed() > Duration::from_secs(900) {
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
        let context = format!("stage {stage:?}");
        let recovered = open(&path);
        verify(&recovered, &model, &format!("{context}, recovered"));
        recovered.checkpoint().expect("checkpoint after recovery");
        drop(recovered);
        let reopened = open(&path);
        verify(
            &reopened,
            &model,
            &format!("{context}, checkpointed and reopened"),
        );
    }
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

/// The WAL a deferral keeps is replayed into resident memory by recovery, so
/// it is bounded by a quarter of the store's resident memory as well as by
/// 256 MiB. A store killed with that much WAL recovers under its limit, and a
/// checkpoint past the bound defers nothing and cuts the WAL.
#[cfg(target_os = "linux")]
#[test]
fn the_wal_kept_for_deferrals_is_bounded_by_memory_and_recovers_under_it() {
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
            "storage::unified::store::checkpoint_delta::reader_deferral_tests::the_wal_kept_for_deferrals_is_bounded_by_memory_and_recovers_under_it",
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
    assert_eq!(scalar(&runtime, "SELECT COUNT(*) AS n FROM side"), rows);
    // Past the bound a checkpoint that may defer does not: it cuts the WAL.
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
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        scan.release();
    });
    let deferred = runtime
        .checkpoint_deferring_read_collections()
        .expect("checkpoint past the bound");
    release.join().expect("release");
    assert!(deferred.is_empty(), "deferred past the bound: {deferred:?}");
    let stats = store.checkpoint_deferral_stats();
    assert_eq!(stats.retained_wal_bytes, 0, "{stats:?}");
    assert_eq!(scalar(&runtime, "SELECT COUNT(*) AS n FROM side"), next);
    drop(store);
    drop(runtime);
    let reopened = open(&path);
    assert_eq!(scalar(&reopened, "SELECT COUNT(*) AS n FROM side"), next);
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
