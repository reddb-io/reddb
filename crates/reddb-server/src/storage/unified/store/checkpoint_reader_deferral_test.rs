//! A checkpoint that finds a reader holding a collection defers it instead of
//! copying it with every writer waiting.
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
const UPDATED: u64 = 200;
const SCAN: Duration = Duration::from_millis(3_600);

fn open_bounded(path: &Path, budget_mb: u64) -> RedDBRuntime {
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(budget_mb * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("open runtime");
    runtime.stop_background_tasks_for_test();
    runtime
}

fn open(path: &Path) -> RedDBRuntime {
    open_bounded(path, 64)
}

fn exec(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn defer_checkpoint(runtime: &RedDBRuntime) -> Vec<String> {
    runtime
        .checkpoint_deferring_read_collections()
        .expect("deferring checkpoint")
        .expect("deferral available")
}

fn query_i64_col(runtime: &RedDBRuntime, sql: &str, col: &str, context: &str) -> Vec<i64> {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("{context}: {sql}: {e}"))
        .result
        .records
        .iter()
        .map(|row| integer(row.get(col)))
        .collect()
}

fn load(runtime: &RedDBRuntime, table: &str, from: u64, to: u64) {
    for start in (from..to).step_by(512) {
        let values = (start..(start + 512).min(to))
            .map(|id| format!("({id}, {}, 'payload-{id}')", id % 7))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            runtime,
            &format!("INSERT INTO {table} (id, score, payload) VALUES {values}"),
        );
    }
}

fn prepare(runtime: &RedDBRuntime) {
    for table in ["ratings", "side"] {
        exec(
            runtime,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)"),
        );
    }
    load(runtime, "ratings", 0, ROWS);
    runtime.checkpoint().expect("baseline checkpoint");
    exec(
        runtime,
        &format!("UPDATE ratings SET score = score + 100 WHERE id < {UPDATED}"),
    );
    take_republished_collections();
    take_deferred_collections();
}

fn scalar(runtime: &RedDBRuntime, sql: &str) -> u64 {
    let result = runtime.execute_query(sql).expect("scalar query");
    let value = result.result.records[0]
        .get("n")
        .expect("column n")
        .display_string();
    value
        .parse::<f64>()
        .unwrap_or_else(|_| panic!("{sql} returned {value}")) as u64
}

fn state(runtime: &RedDBRuntime) -> (u64, u64) {
    (
        scalar(runtime, "SELECT COUNT(*) AS n FROM ratings"),
        scalar(runtime, "SELECT SUM(score) AS n FROM ratings"),
    )
}

fn expected(inserted: u64) -> (u64, u64) {
    let loaded: u64 = (0..ROWS).map(|id| id % 7).sum();
    (ROWS + inserted, loaded + 100 * UPDATED + inserted)
}

/// A scan of a collection held until released or `hold` elapses.
struct HeldScan {
    release: mpsc::Sender<()>,
    thread: std::thread::JoinHandle<()>,
}

impl HeldScan {
    fn start(runtime: &RedDBRuntime, hold: Option<Duration>) -> Self {
        Self::start_on(runtime, "ratings", hold)
    }

    fn spawn(
        runtime: &RedDBRuntime,
        table: &str,
        expect_backing: Option<bool>,
        skip_resident: bool,
        hold: Option<Duration>,
    ) -> Self {
        let manager = runtime
            .db()
            .store()
            .get_collection(table)
            .expect("scanned table");
        if let Some(expected_backing) = expect_backing {
            assert_eq!(manager.has_backing(), expected_backing, "backing mismatch");
        }
        let mut resident = std::collections::HashSet::new();
        if skip_resident {
            manager.for_each_entity(|e| {
                resident.insert(e.id);
                true
            });
        }
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if skip_resident && resident.contains(&entity.id) {
                        return true;
                    }
                    let _ = entered.send(());
                    match hold {
                        Some(d) => {
                            let _ = release_rx.recv_timeout(d);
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

    fn start_on(runtime: &RedDBRuntime, table: &str, hold: Option<Duration>) -> Self {
        Self::spawn(runtime, table, Some(true), true, hold)
    }

    fn start_any(runtime: &RedDBRuntime, table: &str, hold: Duration) -> Self {
        Self::spawn(runtime, table, None, false, Some(hold))
    }

    fn start_resident(runtime: &RedDBRuntime, table: &str, hold: Duration) -> Self {
        Self::spawn(runtime, table, Some(false), false, Some(hold))
    }

    fn release(self) {
        drop(self.release);
        self.thread.join().expect("scan thread");
    }

    fn abandon(self) {
        std::mem::forget(self);
    }
}

fn check_invariants(runtime: &RedDBRuntime, tables: &[String], context: &str) {
    check_invariants_on(runtime, tables, "score", true, context);
}

fn check_invariants_on(
    runtime: &RedDBRuntime,
    tables: &[String],
    column: &str,
    with_payload: bool,
    context: &str,
) {
    for table in tables {
        let payload_col = if with_payload { ", payload" } else { "" };
        let rows: Vec<(i64, i64, String)> = runtime
            .execute_query(&format!(
                "SELECT id, {column}{payload_col} FROM {table} ORDER BY id"
            ))
            .unwrap_or_else(|e| panic!("{context}: scan {table}: {e}"))
            .result
            .records
            .iter()
            .map(|row| {
                let payload = match row.get("payload") {
                    Some(reddb_types::Value::Text(t)) => t.to_string(),
                    None if !with_payload => String::new(),
                    other => panic!("{context}: {table} payload {other:?}"),
                };
                (integer(row.get("id")), integer(row.get(column)), payload)
            })
            .collect();
        let mut ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), rows.len(), "{context}: {table} repeats key");
        let sampled: Vec<&(i64, i64, String)> = if rows.len() <= 3_000 {
            rows.iter().collect()
        } else {
            rows.iter()
                .enumerate()
                .filter(|(i, _)| *i < 50 || *i >= rows.len() - 50 || i % 127 == 0)
                .map(|(_, r)| r)
                .collect()
        };
        for (id, score, payload) in sampled {
            let found = query_i64_col(
                runtime,
                &format!("SELECT {column} FROM {table} WHERE id = {id}"),
                column,
                context,
            );
            assert_eq!(
                found,
                vec![*score],
                "{context}: {table} key {id} ({payload})"
            );
        }
        let mut scores: Vec<i64> = rows.iter().map(|r| r.1).collect();
        scores.sort_unstable();
        scores.dedup();
        for score in scores.iter().take(12) {
            let mut found = query_i64_col(
                runtime,
                &format!("SELECT id FROM {table} WHERE {column} = {score}"),
                "id",
                context,
            );
            found.sort_unstable();
            let expected: Vec<i64> = rows.iter().filter(|r| r.1 == *score).map(|r| r.0).collect();
            assert_eq!(found, expected, "{context}: {table} score {score}");
        }
        if let Some((id, score, _)) = rows.first() {
            let dup = runtime.execute_query(&if with_payload {
                format!(
                    "INSERT INTO {table} (id, {column}, payload) VALUES ({id}, -7, 'duplicate')"
                )
            } else {
                format!("INSERT INTO {table} (id, {column}) VALUES ({id}, -7)")
            });
            assert!(
                dup.as_ref()
                    .is_err_and(|e| e.to_string().contains("primary key")),
                "{context}: {table} accepted duplicate key {id}: {:?}",
                dup.map(|r| r.affected_rows)
            );
            let still = query_i64_col(
                runtime,
                &format!("SELECT {column} FROM {table} WHERE id = {id}"),
                column,
                context,
            );
            assert_eq!(still, vec![*score], "{context}: {table} key {id} after dup");
        }
    }
}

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
        let (s, ins) = (Arc::clone(&stop), Arc::clone(&inserted));
        let thread = std::thread::spawn(move || {
            let (mut longest, mut id) = (Duration::ZERO, first_id);
            while !s.load(Ordering::Acquire) {
                for table in ["ratings", "side"] {
                    let t0 = Instant::now();
                    exec(
                        &runtime,
                        &format!("INSERT INTO {table} (id, score, payload) VALUES ({id}, 1, 'w')"),
                    );
                    longest = longest.max(t0.elapsed());
                }
                ins.fetch_add(1, Ordering::AcqRel);
                id += 1;
                std::thread::sleep(Duration::from_millis(2));
            }
            longest
        });
        while inserted.load(Ordering::Acquire) < 5 {
            std::thread::sleep(Duration::from_millis(5));
        }
        Self {
            stop,
            inserted,
            thread,
        }
    }

    fn stop(self) -> (u64, Duration) {
        self.stop.store(true, Ordering::Release);
        let longest = self.thread.join().expect("writer thread");
        (self.inserted.load(Ordering::Acquire), longest)
    }
}

struct Deadline {
    step: Arc<std::sync::Mutex<String>>,
    done: Arc<AtomicBool>,
}

impl Deadline {
    fn new(test: &'static str, limit: Duration) -> Self {
        #[cfg(target_os = "linux")]
        // SAFETY: lets a debugger attach to this process to dump its stacks.
        unsafe {
            libc::prctl(libc::PR_SET_PTRACER, libc::PR_SET_PTRACER_ANY, 0, 0, 0);
        }
        let step = Arc::new(std::sync::Mutex::new(String::from("start")));
        let done = Arc::new(AtomicBool::new(false));
        let (s, d) = (Arc::clone(&step), Arc::clone(&done));
        std::thread::spawn(move || {
            let started = Instant::now();
            while started.elapsed() < limit {
                if d.load(Ordering::Acquire) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            let cur = s.lock().map(|g| g.clone()).unwrap_or_default();
            use std::io::Write;
            let report = format!(
                "{test}: still at `{cur}` after {limit:?}; threads:\n{}\n{}\n",
                thread_states(),
                thread_stacks()
            );
            let _ = std::io::stderr().write_all(report.as_bytes());
            std::process::abort();
        });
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

fn thread_states() -> String {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return "(no /proc)".into();
    };
    tasks
        .flatten()
        .map(|task| {
            let p = task.path();
            let read = |n: &str| {
                std::fs::read_to_string(p.join(n))
                    .unwrap_or_default()
                    .trim()
                    .to_owned()
            };
            let state = read("status")
                .lines()
                .find(|l| l.starts_with("State:"))
                .unwrap_or_default()
                .to_owned();
            format!(
                "  {} {:?} {state} wchan={}",
                task.file_name().to_string_lossy(),
                read("comm"),
                read("wchan")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn of_ratings(log: Vec<String>) -> Vec<String> {
    log.into_iter()
        .filter(|e| e.starts_with("ratings:"))
        .collect()
}

#[cfg(target_os = "linux")]
fn run_child_test(
    test_name: &str,
    env_key: &str,
    env_val: &Path,
    timeout_secs: Option<u64>,
) -> std::process::Output {
    let mut cmd = std::process::Command::new(std::env::current_exe().expect("test binary"));
    cmd.args([
        "--exact",
        &format!("storage::unified::store::checkpoint_delta::reader_deferral_tests::{test_name}"),
        "--nocapture",
    ])
    .env(env_key, env_val);
    if let Some(secs) = timeout_secs {
        let mut child = cmd
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("child");
        let started = Instant::now();
        while child.try_wait().expect("child status").is_none() {
            if started.elapsed() > Duration::from_secs(secs) {
                let _ = child.kill();
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        child.wait_with_output().expect("child output")
    } else {
        cmd.output().expect("child")
    }
}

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
    defer_checkpoint(&runtime);
    deadline.step("stop writers");
    let checkpoint = started.elapsed();
    std::thread::sleep(Duration::from_millis(100));
    let (inserted_during, longest_wait) = writers.stop();
    let republished = of_ratings(take_republished_collections());
    let deferred = of_ratings(take_deferred_collections());
    assert!(
        republished.is_empty(),
        "checkpoint copied table: {republished:?}"
    );
    assert_eq!(deferred.len(), 1, "checkpoint did not defer: {deferred:?}");
    assert!(
        checkpoint < Duration::from_millis(1_500),
        "took {checkpoint:?}"
    );
    assert!(
        longest_wait < Duration::from_millis(1_500),
        "waited {longest_wait:?}"
    );
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!((stats.deferrals_total, stats.deferred_collections), (1, 1));
    assert!(stats.retained_wal_bytes > 0, "{stats:?}");
    assert_eq!(state(&runtime), expected(inserted_during));

    deadline.step("release the scan");
    scan.release();
    exec(
        &runtime,
        &format!(
            "INSERT INTO ratings (id, score, payload) VALUES ({}, 1, 'after')",
            ROWS + inserted_during
        ),
    );
    let inserted = inserted_during + 1;
    deadline.step("next checkpoint");
    defer_checkpoint(&runtime);
    assert!(of_ratings(take_republished_collections()).is_empty());
    assert!(of_ratings(take_deferred_collections()).is_empty());
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(
        (stats.deferred_collections, stats.retained_wal_bytes),
        (0, 0),
        "{stats:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));
    drop(runtime);

    deadline.step("reopen");
    assert_eq!(state(&open(&path)), expected(inserted));
}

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
        defer_checkpoint(&runtime);
        assert_eq!(of_ratings(take_deferred_collections()).len(), 1);
        deadline.step("inserts after the deferring checkpoint");
        load_scored(&runtime, ROWS, ROWS + AFTER);
        std::process::exit(86);
    }
    let deadline = Deadline::new("crash parent", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("crashed.rdb");
    let output = run_child_test(
        "a_crash_after_a_deferring_checkpoint_recovers_every_change",
        CHILD,
        &path,
        Some(300),
    );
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
    defer_checkpoint(&recovered);
    drop(recovered);
    deadline.step("reopen");
    assert_eq!(state(&open(&path)), expected(AFTER));
}

#[cfg(target_os = "linux")]
fn load_scored(runtime: &RedDBRuntime, from: u64, to: u64) {
    for id in from..to {
        exec(
            runtime,
            &format!("INSERT INTO ratings (id, score, payload) VALUES ({id}, 1, 'w')"),
        );
    }
}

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

    let (mut inserted, mut wal_bytes) = (0, Vec::new());
    for checkpoint in 1..=5 {
        deadline.step(format!("checkpoint {checkpoint}"));
        let writers = Writers::start(&runtime, ROWS + inserted);
        let started = Instant::now();
        defer_checkpoint(&runtime);
        let took = started.elapsed();
        let (written, longest_wait) = writers.stop();
        inserted += written;
        assert!(of_ratings(take_republished_collections()).is_empty());
        assert_eq!(of_ratings(take_deferred_collections()).len(), 1);
        let bound = Duration::from_millis(if checkpoint <= 3 { 1_500 } else { 2_500 });
        assert!(took < bound, "checkpoint {checkpoint} took {took:?}");
        assert!(
            longest_wait < bound,
            "checkpoint {checkpoint}: waited {longest_wait:?}"
        );
        let stats = runtime.db().store().checkpoint_deferral_stats();
        assert_eq!(stats.deferrals_total, checkpoint);
        wal_bytes.push(stats.retained_wal_bytes);
    }
    assert!(
        wal_bytes.windows(2).all(|p| p[0] <= p[1]),
        "kept WAL shrank: {wal_bytes:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));

    set_reader_deferral_wal_bytes_max_for_test(*wal_bytes.last().unwrap());
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        scan.release();
    });
    deadline.step("checkpoint at the WAL bound");
    defer_checkpoint(&runtime);
    set_reader_deferral_wal_bytes_max_for_test(0);
    release.join().expect("release thread");
    assert!(of_ratings(take_deferred_collections()).is_empty());
    take_republished_collections();
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!(
        (stats.deferred_collections, stats.retained_wal_bytes),
        (0, 0),
        "{stats:?}"
    );
    assert_eq!(state(&runtime), expected(inserted));
    drop(runtime);
    assert_eq!(state(&open(&path)), expected(inserted));
}

#[test]
fn without_a_reader_the_checkpoint_writes_the_delta_and_cuts_the_wal() {
    let _deadline = Deadline::new("without_a_reader", Duration::from_secs(180));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open(&directory.path().join("plain.rdb"));
    prepare(&runtime);
    defer_checkpoint(&runtime);
    assert!(of_ratings(take_republished_collections()).is_empty());
    assert!(of_ratings(take_deferred_collections()).is_empty());
    let stats = runtime.db().store().checkpoint_deferral_stats();
    assert_eq!((stats.deferrals_total, stats.retained_wal_bytes), (0, 0));
    assert_eq!(state(&runtime), expected(0));
}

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

type Model = std::collections::BTreeMap<String, std::collections::BTreeMap<i64, (i64, String)>>;

struct Scenario<'a> {
    runtime: &'a RedDBRuntime,
    model: Model,
}

impl Scenario<'_> {
    fn sql(&self, sql: &str) {
        exec(self.runtime, sql);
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
        self.add_score_model_only(table, ids, delta);
    }

    fn add_score_model_only(&mut self, table: &str, ids: std::ops::Range<i64>, delta: i64) {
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

    fn tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self.model.keys().cloned().collect();
        tables.push("concurrent".into());
        tables
    }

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

#[cfg(target_os = "linux")]
fn load_model(directory: &Path) -> Model {
    let text = std::fs::read_to_string(directory.join("model.txt")).expect("model");
    let (mut model, mut table) = (Model::new(), String::new());
    for line in text.lines() {
        if let Some(name) = line.strip_prefix("table\t") {
            table = name.to_owned();
            model.insert(table.clone(), Default::default());
            continue;
        }
        let mut f = line.splitn(3, '\t');
        let (id, score, payload) = (
            f.next().unwrap().parse().unwrap(),
            f.next().unwrap().parse().unwrap(),
            f.next().unwrap().to_owned(),
        );
        model.get_mut(&table).unwrap().insert(id, (score, payload));
    }
    model
}

fn integer(value: Option<&reddb_types::Value>) -> i64 {
    match value {
        Some(reddb_types::Value::Integer(v)) => *v,
        Some(reddb_types::Value::UnsignedInteger(v)) => *v as i64,
        other => panic!("not an integer: {other:?}"),
    }
}

fn verify(runtime: &RedDBRuntime, model: &Model, context: &str) {
    for (table, rows) in model {
        let result = runtime
            .execute_query(&format!(
                "SELECT id, score, payload FROM {table} ORDER BY id"
            ))
            .unwrap_or_else(|e| panic!("{context}: scan {table}: {e}"));
        let found: Vec<(i64, i64, String)> = result
            .result
            .records
            .iter()
            .map(|r| {
                (
                    integer(r.get("id")),
                    integer(r.get("score")),
                    match r.get("payload") {
                        Some(reddb_types::Value::Text(t)) => t.to_string(),
                        other => panic!("{context}: payload {other:?}"),
                    },
                )
            })
            .collect();
        let expected: Vec<(i64, i64, String)> = rows
            .iter()
            .map(|(id, (s, p))| (*id, *s, p.clone()))
            .collect();
        if found != expected {
            let first = found.iter().zip(&expected).position(|(f, e)| f != e);
            panic!(
                "{context}: {table} has {} rows, expected {}; diff at {first:?}: {:?} vs {:?}",
                found.len(),
                expected.len(),
                first.map(|i| &found[i]),
                first.map(|i| &expected[i]),
            );
        }
        let mut keys: Vec<i64> = rows.keys().copied().step_by(97).collect();
        keys.push(1_000_000);
        keys.extend(1_000..1_003);
        for key in keys {
            let found = query_i64_col(
                runtime,
                &format!("SELECT score FROM {table} WHERE id = {key}"),
                "score",
                context,
            )
            .into_iter()
            .next();
            assert_eq!(
                found,
                rows.get(&key).map(|r| r.0),
                "{context}: {table} key {key}"
            );
        }
    }
    if let Some(rows) = model.get("ratings") {
        for id in [5i64, 1_050, 5_005, ROWS as i64 + 60] {
            let found = query_i64_col(
                runtime,
                &format!("SELECT id FROM ratings WHERE payload = 'p-ratings-{id}'"),
                "id",
                context,
            );
            let expected: Vec<i64> = rows.get(&id).map(|_| id).into_iter().collect();
            assert_eq!(found, expected, "{context}: ratings payload {id}");
        }
        for score in [3, 103, 1_003, 7_003] {
            let mut found = query_i64_col(
                runtime,
                &format!("SELECT id FROM ratings WHERE score = {score} ORDER BY id"),
                "id",
                context,
            );
            found.sort_unstable();
            let expected: Vec<i64> = rows
                .iter()
                .filter(|(_, r)| r.0 == score)
                .map(|(id, _)| *id)
                .collect();
            assert_eq!(found, expected, "{context}: ratings score {score}");
        }
    }
    for gone in ["doomed", "transient"] {
        if !model.contains_key(gone) {
            assert!(
                runtime
                    .execute_query(&format!("SELECT id FROM {gone}"))
                    .map_or(true, |r| r.result.records.is_empty()),
                "{context}: dropped table {gone} came back"
            );
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Profile {
    Bounded,
    Unbounded,
    Control,
}

fn open_profile(path: &Path, profile: Profile) -> RedDBRuntime {
    if profile != Profile::Unbounded {
        return open(path);
    }
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_storage_profile(
                crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("paged profile")
            .with_memory_budget(256 * 1024 * 1024),
    )
    .expect("open runtime");
    runtime.stop_background_tasks_for_test();
    assert!(runtime.db().is_paged(), "unbounded profile must be paged");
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

struct ConcurrentWriter {
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<()>,
}

impl ConcurrentWriter {
    fn start(runtime: &RedDBRuntime, directory: &Path) -> Self {
        let runtime = runtime.clone();
        let log_path = directory.join("concurrent.log");
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            use std::io::Write;
            let mut log = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .expect("concurrent log");
            let mut next = std::fs::read_to_string(&log_path)
                .map(|t| t.lines().count() as u64)
                .unwrap_or(0);
            while !s.load(Ordering::Acquire) {
                exec(
                    &runtime,
                    &format!("INSERT INTO concurrent (id, score, payload) VALUES ({next}, 1, 'c')"),
                );
                writeln!(log, "{next}").expect("log");
                log.flush().expect("flush");
                next += 1;
                std::thread::sleep(Duration::from_millis(3));
            }
        });
        Self { stop, thread }
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Release);
        self.thread.join().expect("concurrent writer");
    }
}

fn verify_concurrent(runtime: &RedDBRuntime, directory: &Path, context: &str) {
    let returned = std::fs::read_to_string(directory.join("concurrent.log"))
        .map(|t| t.lines().count() as i64)
        .unwrap_or(0);
    let found = query_i64_col(
        runtime,
        "SELECT id FROM concurrent ORDER BY id",
        "id",
        context,
    );
    let prefix = found.len() as i64;
    assert!(
        found.iter().copied().eq(0..prefix) && (returned..=returned + 1).contains(&prefix),
        "{context}: {returned} concurrent inserts returned, found {prefix}: {:?}",
        &found[..found.len().min(20)]
    );
}

fn deferral_scenario(directory: &Path, stage: Option<&str>, profile: Profile, deadline: &Deadline) {
    let scans_held = profile == Profile::Bounded;
    let runtime = open_profile(&directory.join("store.rdb"), profile);
    let mut scenario = Scenario {
        runtime: &runtime,
        model: Model::new(),
    };
    let checkpoint = |scenario: &Scenario, name: &str, deferring: bool| {
        deadline.step(format!("checkpoint {name}"));
        scenario.save(directory);
        let point = stage
            .and_then(|s| s.strip_prefix(name))
            .and_then(|r| r.strip_prefix(':'))
            .map(|p| match p {
                "collections" => "collections",
                "published" => "published",
                "cut" => "cut",
                other => panic!("unknown kill point {other}"),
            });
        let writer =
            (name != "baseline").then(|| ConcurrentWriter::start(scenario.runtime, directory));
        arm_checkpoint_kill(point);
        let deferred = if deferring && profile != Profile::Control {
            defer_checkpoint(scenario.runtime)
        } else {
            scenario.runtime.checkpoint().expect("checkpoint");
            Vec::new()
        };
        arm_checkpoint_kill(None);
        if let Some(w) = writer {
            w.stop();
        }
        assert!(point.is_none(), "kill at {name}:{point:?} was not reached");
        if stage.is_none() && name != "first-deferral" {
            check_invariants(
                scenario.runtime,
                &scenario.tables(),
                &format!("{profile:?} after {name}"),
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
        let exp: Vec<String> = if scans_held {
            expected.iter().map(|s| s.to_string()).collect()
        } else {
            Vec::new()
        };
        assert_eq!(deferred, exp, "{context}");
    };

    deadline.step("setup");
    scenario.create("ratings");
    scenario.insert("ratings", 0..ROWS as i64, |id| id % 7);
    scenario.sql("CREATE INDEX ratings_score ON ratings (score)");
    scenario.create("side");
    scenario.insert("side", 0..2_000, |id| id % 5);
    scenario.create("doomed");
    scenario.insert("doomed", 0..100, |id| id);
    scenario.create("copied");
    scenario.insert("copied", 0..9_000, |id| id % 5);
    scenario.sql("CREATE INDEX copied_score ON copied (score)");
    scenario.sql("CREATE TABLE concurrent (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    checkpoint(&scenario, "baseline", false);

    deadline.step("changes before the first deferral");
    scenario.add_score("ratings", 0..UPDATED as i64, 100);
    scenario.delete("ratings", 1_000..1_100);
    scenario.insert("ratings", ROWS as i64..ROWS as i64 + 50, |_| 3);
    scenario.add_score("side", 0..300, 1_000);
    scenario.delete("side", 1_500..1_600);
    {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        set_current_connection_id(901);
        scenario.sql("BEGIN");
        scenario.sql("UPDATE ratings SET score = score + 7000 WHERE id >= 5000 AND id < 5010");
        set_current_connection_id(902);
        scenario.sql("BEGIN");
        scenario.sql("UPDATE ratings SET score = score + 9000 WHERE id >= 6000 AND id < 6010");
        scenario.sql("DELETE FROM side WHERE id >= 1000 AND id < 1010");
        clear_current_connection_id();
    }
    let scan = scans_held.then(|| HeldScan::start_on(&runtime, "ratings", None));
    let deferred = checkpoint(&scenario, "first-deferral", true);
    expect_deferred(deferred, &["ratings"], "first deferral");
    if let Some(s) = scan {
        s.release();
    }
    stop_after(&scenario, "after-first-deferral");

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
            &format!("{profile:?} after first deferral"),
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
    scenario.add_score("copied", 0..9_000, 1);
    scenario.create("late");
    scenario.insert("late", 0..300, |id| id % 4);
    scenario.sql("CREATE INDEX late_score ON late (score)");

    let scans = scans_held.then(|| {
        (
            HeldScan::start_on(&runtime, "ratings", None),
            HeldScan::start_on(&runtime, "side", None),
        )
    });
    let late_scan =
        scans_held.then(|| HeldScan::start_resident(&runtime, "late", Duration::from_secs(120)));
    if scans_held {
        let reader = runtime.clone();
        set_checkpoint_hook(move || {
            HeldScan::start_any(&reader, "copied", Duration::from_secs(3)).abandon()
        });
    }
    let deferred = checkpoint(&scenario, "second-deferral", true);
    if let Some(s) = late_scan {
        s.release();
    }
    expect_deferred(deferred, &["copied", "ratings", "side"], "second deferral");
    stop_after(&scenario, "after-second-deferral");

    scenario.add_score("ratings", 4_000..4_010, 3);
    scenario.delete("side", 0..10);
    scenario.insert("fresh", 50..60, |id| id);
    scenario.insert("late", 300..320, |id| id % 4);
    scenario.add_score("late", 0..10, 5);
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        if let Some((a, b)) = scans {
            a.release();
            b.release();
        }
    });
    checkpoint(&scenario, "explicit", false);
    release.join().expect("release scans");
    assert!(runtime
        .db()
        .store()
        .checkpoint_deferred_collections()
        .is_empty());
    verify(&runtime, &scenario.model, "after the explicit checkpoint");
    verify_concurrent(&runtime, directory, "after the explicit checkpoint");
    scenario.save(directory);
}

#[test]
fn the_deferral_scenario_without_deferral() {
    let deadline = Deadline::new("control scenario", Duration::from_secs(420));
    let directory = tempfile::tempdir().expect("temporary store");
    deferral_scenario(directory.path(), None, Profile::Control, &deadline);
}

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
    let output = run_child_test(test, CHILD, directory.path(), Some(500));
    use std::os::unix::process::ExitStatusExt;
    let ok = if stage.is_some() {
        output.status.signal() == Some(libc::SIGKILL)
    } else {
        output.status.success()
    };
    assert!(
        ok,
        "stage {stage:?}: {:?}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let model = load_model(directory.path());
    let path = directory.path().join("store.rdb");
    let context = format!("{profile:?} stage {stage:?}");
    let tables: Vec<String> = model
        .keys()
        .cloned()
        .chain(std::iter::once("concurrent".into()))
        .collect();
    let check_all = |rt: &RedDBRuntime, label: &str| {
        let ctx = format!("{context}, {label}");
        verify(rt, &model, &ctx);
        check_invariants(rt, &tables, &ctx);
    };
    deadline.step("recover");
    let recovered = open_profile(&path, profile);
    check_all(&recovered, "recovered");
    verify_concurrent(
        &recovered,
        directory.path(),
        &format!("{context}, recovered"),
    );
    deadline.step("deferring checkpoint after recovery");
    let scan = (profile == Profile::Bounded)
        .then(|| HeldScan::start(&recovered, Some(Duration::from_millis(1_500))));
    recovered
        .checkpoint_deferring_read_collections()
        .expect("deferring checkpoint after recovery");
    if let Some(s) = scan {
        s.release();
    }
    check_all(&recovered, "deferring checkpoint after recovery");
    drop(recovered);
    deadline.step("reopen");
    let reopened = open_profile(&path, profile);
    check_all(&reopened, "reopened after it");
    reopened.checkpoint().expect("explicit checkpoint");
    drop(reopened);
    let reopened = open_profile(&path, profile);
    check_all(&reopened, "explicit checkpoint and reopen");
    verify_concurrent(
        &reopened,
        directory.path(),
        &format!("{context}, at the end"),
    );
}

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

fn fill_side(runtime: &RedDBRuntime, first: u64, count: u64) {
    let payload = "x".repeat(1_000);
    for start in (first..first + count).step_by(128) {
        let values = (start..(start + 128).min(first + count))
            .map(|id| format!("({id}, 1, '{payload}')"))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            runtime,
            &format!("INSERT INTO side (id, score, payload) VALUES {values}"),
        );
    }
}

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
        assert!(
            cap <= limit / 4,
            "WAL bound {cap} ignores memory limit {limit}"
        );
        deadline.step("deferring checkpoint");
        let scan = HeldScan::start(&runtime, None);
        assert_eq!(defer_checkpoint(&runtime), vec!["ratings".to_string()]);
        scan.release();
        deadline.step("fill the WAL");
        let mut rows = 0;
        while store.wal_bytes() < cap / 20 * 19 && rows < 1_000_000 {
            fill_side(&runtime, rows, 256);
            rows += 256;
        }
        assert!(
            store.checkpoint_deferral_stats().retained_wal_bytes > 0
                && store.wal_bytes() >= cap / 20 * 19,
            "WAL cut early: {} of {cap}",
            store.wal_bytes()
        );
        std::fs::write(directory.join("rows"), rows.to_string()).expect("rows");
        kill_now();
    }
    let deadline = Deadline::new("WAL bound", Duration::from_secs(900));
    let directory = tempfile::tempdir().expect("temporary store");
    let output = run_child_test(
        "the_wal_kept_for_deferrals_is_bounded_by_memory_and_recovers_under_it",
        CHILD,
        directory.path(),
        None,
    );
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
    assert_side_holds(&runtime, rows, "recovered under memory limit");
    deadline.step("past the bound");
    let store = runtime.db().store();
    let cap = store.reader_deferral_wal_bytes_max();
    let mut next = rows;
    while store.wal_bytes() < cap {
        fill_side(&runtime, next, 256);
        next += 256;
    }
    exec(
        &runtime,
        "UPDATE ratings SET score = score + 1 WHERE id < 10",
    );
    let scan = HeldScan::start(&runtime, None);
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        scan.release();
    });
    let deferred = defer_checkpoint(&runtime);
    release.join().expect("release");
    assert!(deferred.is_empty(), "deferred past bound: {deferred:?}");
    assert_eq!(store.checkpoint_deferral_stats().retained_wal_bytes, 0);
    assert_side_holds(&runtime, next, "past the bound");
    assert_eq!(state(&runtime), expected_with_first_ten_bumped());
    drop(store);
    drop(runtime);
    let reopened = open(&path);
    assert_side_holds(&reopened, next, "reopened");
    assert_eq!(state(&reopened), expected_with_first_ten_bumped());
}

#[cfg(target_os = "linux")]
fn assert_side_holds(runtime: &RedDBRuntime, rows: u64, context: &str) {
    let payload = "x".repeat(1_000);
    let records = runtime
        .execute_query("SELECT id, score, payload FROM side ORDER BY id")
        .expect("scan side")
        .result
        .records;
    assert_eq!(records.len() as u64, rows, "{context}: rows of side");
    for (exp, row) in records.iter().enumerate() {
        assert_eq!(integer(row.get("id")), exp as i64, "{context}: id");
        assert_eq!(integer(row.get("score")), 1, "{context}: score of {exp}");
        match row.get("payload") {
            Some(reddb_types::Value::Text(t)) if **t == *payload => {}
            other => panic!(
                "{context}: payload of {exp}: {:?}",
                other.map(|v| v.display_string().len())
            ),
        }
    }
}

#[cfg(target_os = "linux")]
fn expected_with_first_ten_bumped() -> (u64, u64) {
    let (rows, sum) = expected(0);
    (rows, sum + 10)
}

#[test]
#[ignore = "measurement: writes about 200 MiB"]
fn measure_the_write_stall_with_200_mib_of_kept_wal() {
    let _deadline = Deadline::new("200 MiB measurement", Duration::from_secs(3_000));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open_bounded(&directory.path().join("big.rdb"), 4 * 1024);
    prepare(&runtime);
    let store = runtime.db().store();
    let _scan = HeldScan::start(&runtime, None);
    let (mut rows, mut filled) = (0, 0);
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
        let deferred = defer_checkpoint(&runtime);
        let took = started.elapsed();
        let (written, longest) = writers.stop();
        rows += written + 10;
        eprintln!(
            "{label}: WAL {} MiB, checkpoint {took:?}, longest {longest:?}, deferred {deferred:?}",
            store.wal_bytes() / (1024 * 1024)
        );
    };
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

fn load_wide_rows(runtime: &RedDBRuntime, table: &str) {
    let rows = 2 * crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS as usize + 500;
    for start in (0..rows).step_by(500) {
        let values = (start..(start + 500).min(rows))
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            runtime,
            &format!("INSERT INTO {table} (id, grp) VALUES {values}"),
        );
    }
}

fn wide_store(directory: &Path) -> RedDBRuntime {
    let runtime = open_bounded(&directory.join("wide.rdb"), 256);
    for table in ["wide", "other"] {
        exec(
            &runtime,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER)"),
        );
    }
    load_wide_rows(&runtime, "wide");
    runtime.checkpoint().expect("baseline");
    runtime
}

#[test]
fn a_cursor_pinning_a_table_does_not_make_every_statement_checkpoint() {
    let _deadline = Deadline::new("volume backoff", Duration::from_secs(300));
    crate::storage::unified::store::set_volume_deferral_for_test(Some(true));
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
    let (cp0, def0) = (checkpoints(), deferrals());
    for id in 0..40 {
        std::thread::sleep(Duration::from_millis(10));
        exec(
            &runtime,
            &format!("INSERT INTO other (id, grp) VALUES ({id}, 0)"),
        );
    }
    let (taken, deferred) = (checkpoints() - cp0, deferrals() - def0);
    drop(cursor);
    assert!(taken <= 2, "40 statements took {taken} checkpoints");
    assert!(deferred <= 1, "40 statements deferred {deferred} times");
    runtime.checkpoint().expect("checkpoint");
    assert!(runtime
        .db()
        .store()
        .checkpoint_deferred_collections()
        .is_empty());
}

#[test]
fn a_stale_staged_copy_is_not_taken_for_a_reader() {
    let _deadline = Deadline::new("stale staged copy", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = Arc::new(wide_store(directory.path()));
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
        let (rt, s) = (Arc::clone(&runtime), Arc::clone(&stop));
        let writer = std::thread::spawn(move || {
            let first = 10_000_000 + round * 1_000_000;
            let mut id = first;
            while !s.load(Ordering::Relaxed) {
                exec(&rt, &format!("INSERT INTO wide (id, grp) VALUES ({id}, 7)"));
                id += 1;
                std::thread::sleep(Duration::from_millis(2));
            }
            id - first
        });
        std::thread::sleep(Duration::from_millis(50));
        let deferred = defer_checkpoint(&runtime);
        stop.store(true, Ordering::Relaxed);
        written += writer.join().expect("writer");
        assert!(deferred.is_empty(), "round {round}: deferred {deferred:?}");
        assert_eq!(
            runtime
                .db()
                .store()
                .checkpoint_deferral_stats()
                .retained_wal_bytes,
            0
        );
    }
    let total = 2 * crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS + 500 + written;
    assert_eq!(scalar(&runtime, "SELECT COUNT(*) AS n FROM wide"), total);
    assert_eq!(
        scalar(&runtime, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
        6_000
    );
}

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
    let stop = Arc::new(AtomicBool::new(false));
    let (rt1, s1) = (Arc::clone(&runtime), Arc::clone(&stop));
    let scanner = std::thread::spawn(move || {
        let mut scans = 0u64;
        while !s1.load(Ordering::Relaxed) {
            exec(&rt1, "SELECT COUNT(*) AS n FROM wide WHERE grp = 0");
            scans += 1;
        }
        scans
    });
    let (rt2, s2) = (Arc::clone(&runtime), Arc::clone(&stop));
    let writer = std::thread::spawn(move || {
        let (mut longest, mut id) = (Duration::ZERO, 0);
        while !s2.load(Ordering::Relaxed) {
            let t0 = Instant::now();
            exec(
                &rt2,
                &format!("INSERT INTO other (id, grp) VALUES ({id}, 0)"),
            );
            longest = longest.max(t0.elapsed());
            id += 1;
            std::thread::sleep(Duration::from_millis(5));
        }
        longest
    });
    std::thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    let _deferred = defer_checkpoint(&runtime);
    let took = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let _ = scanner.join().expect("scanner");
    let longest = writer.join().expect("writer");
    assert!(
        longest < took + Duration::from_secs(1),
        "write waited {longest:?} > {took:?}"
    );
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
fn volume_checkpoint_deferral_is_off_unless_turned_on() {
    use crate::storage::unified::store::volume_deferral_setting;
    for (input, exp) in [
        (None, false),
        (Some("false"), false),
        (Some(""), false),
        (Some("true"), true),
        (Some(" ON "), true),
    ] {
        assert_eq!(volume_deferral_setting(input), exp);
    }
}

#[test]
fn a_first_base_left_uninstalled_then_a_delta_keeps_every_index() {
    let _deadline = Deadline::new("first base left uninstalled", Duration::from_secs(300));
    let directory = tempfile::tempdir().expect("temporary store");
    let path = directory.path().join("fresh.rdb");
    let runtime = open(&path);
    exec(
        &runtime,
        "CREATE TABLE fresh (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)",
    );
    exec(&runtime, "CREATE INDEX fresh_score ON fresh (score)");
    let insert = |rt: &RedDBRuntime, ids: std::ops::Range<u64>, score: Option<u64>| {
        let values = ids
            .map(|id| format!("({id}, {}, 'p-{id}')", score.unwrap_or(id % 7)))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            rt,
            &format!("INSERT INTO fresh (id, score, payload) VALUES {values}"),
        );
    };
    for start in (0..2_000).step_by(500) {
        insert(&runtime, start..start + 500, None);
    }
    let tables = vec!["fresh".to_string()];
    let scan = HeldScan::start_resident(&runtime, "fresh", Duration::from_secs(120));
    let deferred = defer_checkpoint(&runtime);
    scan.release();
    assert!(
        deferred.is_empty(),
        "never-published table deferred: {deferred:?}"
    );
    check_invariants(&runtime, &tables, "after first publication under scan");
    insert(&runtime, 2_000..2_010, Some(9));
    exec(&runtime, "UPDATE fresh SET score = 100 WHERE id = 5");
    runtime.checkpoint().expect("plain checkpoint");
    check_invariants(&runtime, &tables, "after next checkpoint");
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
    check_invariants(&reopened, &tables, "after reopen");
    assert_eq!(scalar(&reopened, "SELECT COUNT(*) AS n FROM fresh"), 2_010);
}

#[test]
fn readers_of_a_table_while_it_is_copied_and_installed() {
    let _deadline = Deadline::new("readers during a reserved copy", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = Arc::new(wide_store(directory.path()));
    assert_eq!(
        runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 6000")
            .expect("update")
            .affected_rows,
        6_000
    );
    let stop = Arc::new(AtomicBool::new(false));
    let spawn = |work: Box<dyn Fn(&RedDBRuntime) + Send>, pause: Duration| {
        let (rt, s) = (Arc::clone(&runtime), Arc::clone(&stop));
        std::thread::spawn(move || {
            let (mut longest, mut done) = (Duration::ZERO, 0u64);
            while !s.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                work(&rt);
                longest = longest.max(t0.elapsed());
                done += 1;
                std::thread::sleep(pause);
            }
            (longest, done)
        })
    };
    let scans = spawn(
        Box::new(|rt| {
            assert_eq!(
                scalar(rt, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
                6_000
            )
        }),
        Duration::from_millis(20),
    );
    let lookups = spawn(
        Box::new(|rt| {
            assert_eq!(
                rt.execute_query("SELECT grp FROM wide WHERE id = 30001")
                    .expect("lookup")
                    .result
                    .records
                    .len(),
                1
            )
        }),
        Duration::from_millis(5),
    );
    let cursors = spawn(
        Box::new(|rt| {
            let mgr = rt.db().store().get_collection("wide").expect("wide");
            if let Some(mut cursor) = mgr.try_paged_physical_cursor().expect("cursor") {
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
        Box::new(|rt| {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            exec(rt, &format!("INSERT INTO other (id, grp) VALUES ({id}, 0)"));
        }),
        Duration::from_millis(5),
    );
    std::thread::sleep(Duration::from_millis(200));
    let started = Instant::now();
    let _deferred = defer_checkpoint(&runtime);
    let took = started.elapsed();
    std::thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::Relaxed);
    let (longest_scan, _) = scans.join().expect("scans");
    let _ = lookups.join().expect("lookups");
    let _ = cursors.join().expect("cursors");
    let (longest_write, _) = writes.join().expect("writes");
    assert!(
        longest_scan <= took + Duration::from_secs(2),
        "scan waited {longest_scan:?}"
    );
    assert!(
        longest_write < took + Duration::from_secs(2),
        "write waited {longest_write:?}"
    );
    check_invariants_on(
        &runtime,
        &["wide".into(), "other".into()],
        "grp",
        false,
        "after copy",
    );
}

#[test]
fn a_reader_of_two_tables_does_not_deadlock_a_copy_that_cannot_be_deferred() {
    let _deadline = Deadline::new("reader of two tables", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = wide_store(directory.path());
    load_wide_rows(&runtime, "other");
    runtime.checkpoint().expect("other on disk");
    for table in ["wide", "other"] {
        exec(
            &runtime,
            &format!("UPDATE {table} SET grp = 1 WHERE id < 6000"),
        );
    }
    runtime
        .db()
        .store()
        .forget_checkpoint_version_for_test("other");
    let wide = runtime.db().store().get_collection("wide").expect("wide");
    let other = runtime.db().store().get_collection("other").expect("other");
    assert!(wide.has_backing() && other.has_backing());
    let mut resident = std::collections::HashSet::new();
    other.for_each_entity(|e| {
        resident.insert(e.id);
        true
    });
    let (go, go_rx) = mpsc::channel::<()>();
    let (entered, entered_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut waited = None;
        other
            .try_for_each_entity(usize::MAX, |e| {
                if resident.contains(&e.id) {
                    return true;
                }
                let _ = entered.send(());
                let _ = go_rx.recv_timeout(Duration::from_secs(120));
                std::thread::sleep(Duration::from_millis(300));
                let t0 = Instant::now();
                wide.try_for_each_entity(usize::MAX, |_| false)
                    .expect("read wide");
                waited = Some(t0.elapsed());
                false
            })
            .expect("read other");
        waited.expect("reader read wide")
    });
    entered_rx.recv().expect("reader holds other");
    set_checkpoint_hook(move || {
        let _ = go.send(());
    });
    let deferred = defer_checkpoint(&runtime);
    let waited = reader.join().expect("reader");
    assert!(
        waited < Duration::from_secs(2),
        "reader waited {waited:?} for wide"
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
        &["wide".into(), "other".into()],
        "grp",
        false,
        "after checkpoint",
    );
}

#[test]
fn a_due_checkpoint_waits_for_many_held_tables_within_one_budget() {
    const TABLES: usize = 6;
    let _deadline = Deadline::new("due budget", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let runtime = open_bounded(&directory.path().join("held.rdb"), 1024);
    let tables: Vec<String> = (0..TABLES).map(|i| format!("held{i}")).collect();
    for table in &tables {
        exec(
            &runtime,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)"),
        );
        load(&runtime, table, 0, 10_000);
    }
    runtime.checkpoint().expect("baseline checkpoint");
    let change = |round: u64| {
        let limit = if round == 0 { 9_000 } else { 10 + round };
        for table in &tables {
            exec(
                &runtime,
                &format!("UPDATE {table} SET score = score + 1 WHERE id < {limit}"),
            );
        }
    };
    change(0);
    let scans: Vec<HeldScan> = tables
        .iter()
        .map(|t| HeldScan::start_on(&runtime, t, None))
        .collect();
    let mut work = Duration::ZERO;
    for round in 1..=3 {
        let t0 = Instant::now();
        let deferred = defer_checkpoint(&runtime);
        work = work.max(t0.elapsed());
        assert_eq!(deferred.len(), TABLES, "round {round}: {deferred:?}");
        change(round);
    }
    assert!(runtime.db().store().deferral_due(), "deferral must be due");
    let t0 = Instant::now();
    let deferred = defer_checkpoint(&runtime);
    let took = t0.elapsed();
    assert_eq!(deferred.len(), TABLES, "{deferred:?}");
    assert!(
        took < work + Duration::from_millis(3_800),
        "due took {took:?}, earlier {work:?}"
    );
    for s in scans {
        s.release();
    }
    runtime.checkpoint().expect("explicit checkpoint");
    check_invariants(&runtime, &tables, "after explicit checkpoint");
}

#[cfg(target_os = "linux")]
#[test]
fn an_unbounded_store_defers_a_table_whose_data_tree_a_reader_holds() {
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
        exec(
            &runtime,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)",
        );
        exec(&runtime, "CREATE INDEX t_score ON t (score)");
        load(&runtime, "t", 0, 2_000);
        runtime.checkpoint().expect("baseline checkpoint");
        exec(&runtime, "UPDATE t SET score = score + 100 WHERE id < 50");
        let pinned = runtime
            .db()
            .store()
            .btree_indices
            .read()
            .get("t")
            .cloned()
            .expect("published data tree");
        assert_eq!(defer_checkpoint(&runtime), vec!["t".to_string()]);
        check_invariants(&runtime, &tables, "unbounded, deferred");
        load(&runtime, "t", 2_000, 2_100);
        exec(
            &runtime,
            "UPDATE t SET score = 50 WHERE id >= 100 AND id < 110",
        );
        drop(pinned);
        kill_now();
    }
    let _deadline = Deadline::new("unbounded deferral", Duration::from_secs(600));
    let directory = tempfile::tempdir().expect("temporary store");
    let output = run_child_test(
        "an_unbounded_store_defers_a_table_whose_data_tree_a_reader_holds",
        CHILD,
        directory.path(),
        None,
    );
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(libc::SIGKILL),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let path = directory.path().join("store.rdb");
    let expect = |rt: &RedDBRuntime, ctx: &str| {
        assert_eq!(scalar(rt, "SELECT COUNT(*) AS n FROM t"), 2_100, "{ctx}");
        assert_eq!(
            scalar(rt, "SELECT COUNT(*) AS n FROM t WHERE score >= 100"),
            50,
            "{ctx}"
        );
        assert_eq!(
            scalar(rt, "SELECT COUNT(*) AS n FROM t WHERE score = 50"),
            10,
            "{ctx}"
        );
        check_invariants(rt, &tables, ctx);
    };
    let recovered = open_profile(&path, Profile::Unbounded);
    expect(&recovered, "unbounded, recovered");
    assert!(defer_checkpoint(&recovered).is_empty());
    expect(&recovered, "unbounded, published after recovery");
    drop(recovered);
    expect(
        &open_profile(&path, Profile::Unbounded),
        "unbounded, reopened",
    );
}
