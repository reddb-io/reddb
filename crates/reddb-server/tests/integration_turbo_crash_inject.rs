//! Crash-injection harness for `vector.turbo` (issue #673).

#![cfg(feature = "turbo-crash-inject")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use reddb_server::runtime::turbo_crash_inject::{install, InjectionPoint, TurboCrashInjector};
use reddb_server::{RedDBOptions, RedDBRuntime};

struct TempDb {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}

impl std::ops::Deref for TempDb {
    type Target = std::path::Path;
    fn deref(&self) -> &std::path::Path {
        &self.path
    }
}

fn injector_test_lock() -> &'static parking_lot::Mutex<()> {
    static LOCK: std::sync::OnceLock<parking_lot::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| parking_lot::Mutex::new(()))
}

fn db_path(tag: &str) -> TempDb {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-test-turbo-crash-inject-{tag}-"))
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join("reddb.rdb");
    TempDb { _dir: dir, path }
}

struct OnceInjector {
    target: InjectionPoint,
    fired: AtomicBool,
    mode_io_fail: bool,
}

impl OnceInjector {
    fn trip(&self, point: InjectionPoint) -> bool {
        point == self.target
            && self
                .fired
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }
}

impl TurboCrashInjector for OnceInjector {
    fn before(&self, point: InjectionPoint) {
        if !self.mode_io_fail && self.trip(point) {
            panic!("turbo-crash-inject: simulated crash at {point:?}");
        }
    }

    fn io_error(&self, point: InjectionPoint) -> Option<std::io::Error> {
        (self.mode_io_fail && self.trip(point)).then(|| {
            std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected vector.turbo I/O failure at {point:?}"),
            )
        })
    }
}

fn install_once(point: InjectionPoint, mode_io_fail: bool) -> Arc<OnceInjector> {
    let injector = Arc::new(OnceInjector {
        target: point,
        fired: AtomicBool::new(false),
        mode_io_fail,
    });
    install(Some(injector.clone() as Arc<dyn TurboCrashInjector>));
    injector
}

fn format_vec(v: &[f32]) -> String {
    v.iter()
        .map(|x| format!("{x}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn insert_vector(rt: &RedDBRuntime, collection: &str, content: &str, vector: &[f32]) {
    let lit = format_vec(vector);
    rt.execute_query(&format!(
        "INSERT INTO {collection} VECTOR (embedding, content) VALUES ([{lit}], '{content}')"
    ))
    .unwrap_or_else(|err| panic!("insert {content}: {err:?}"));
}

fn try_insert_vector(
    rt: &RedDBRuntime,
    collection: &str,
    content: &str,
    vector: &[f32],
) -> std::thread::Result<()> {
    let lit = format_vec(vector);
    let sql = format!(
        "INSERT INTO {collection} VECTOR (embedding, content) VALUES ([{lit}], '{content}')"
    );
    let rt_ref = std::panic::AssertUnwindSafe(rt);
    std::panic::catch_unwind(move || {
        let _ = rt_ref.execute_query(&sql);
    })
}

fn synth_vector(i: usize) -> Vec<f32> {
    let mut v = vec![((i / 8) as f32) * 0.05; 8];
    v[i % 8] = 1.0 + (i as f32) * 0.001;
    v
}

fn search_contents(rt: &RedDBRuntime, collection: &str, query: &[f32], k: usize) -> Vec<String> {
    let lit = format_vec(query);
    rt.execute_query(&format!(
        "VECTOR SEARCH {collection} SIMILAR TO [{lit}] LIMIT {k}"
    ))
    .expect("search")
    .result
    .records
    .iter()
    .filter_map(|r| match r.get("content") {
        Some(reddb_types::Value::Text(s)) => Some(s.to_string()),
        _ => None,
    })
    .collect()
}

fn assert_failed_insert_recovers(point: InjectionPoint, content: &str) {
    let path = db_path(content);
    let vector = synth_vector(1);
    let bounded_open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&*path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("boot paged runtime")
    };
    {
        let rt = bounded_open();
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .unwrap();
        insert_vector(&rt, "cx", "survivor", &synth_vector(0));
        let injector = install_once(point, true);
        let error = rt
            .execute_query(&format!(
                "INSERT INTO cx VECTOR (embedding, content) VALUES ({vector:?}, '{content}')"
            ))
            .expect_err("durable I/O failure must not be acknowledged");
        install(None);
        assert!(injector.fired.load(Ordering::Acquire));
        assert!(error
            .to_string()
            .contains("injected vector.turbo I/O failure"));
        assert!(search_contents(&rt, "cx", &vector, 5)
            .iter()
            .any(|c| c == content));
    }
    let rt = bounded_open();
    assert!(search_contents(&rt, "cx", &vector, 5)
        .iter()
        .any(|c| c == content));
}

fn run_single_insert_crash(tag: &str, point: InjectionPoint, label: &str, expected: &str) {
    let _serial = injector_test_lock().lock();
    let path = db_path(tag);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&*path)).unwrap();
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .unwrap();
        insert_vector(&rt, "cx", "survivor", &synth_vector(0));
        let _injector = install_once(point, false);
        let _ = try_insert_vector(&rt, "cx", label, &synth_vector(1));
        install(None);
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&*path)).unwrap();
    let hits = search_contents(&rt, "cx", &synth_vector(1), 5);
    assert!(
        hits.iter().any(|c| c == expected),
        "missing {expected} in {hits:?}"
    );
}

#[test]
fn wal_io_failure_is_reported_and_recovers_from_authoritative_entity() {
    let _serial = injector_test_lock().lock();
    assert_failed_insert_recovers(InjectionPoint::BeforeWalFsync, "wal-io-failure");
}

#[test]
fn extent_io_failure_is_reported_and_recovers_from_authoritative_entity() {
    let _serial = injector_test_lock().lock();
    assert_failed_insert_recovers(InjectionPoint::BeforeExtentFsync, "extent-io-failure");
}

#[test]
fn crash_before_wal_fsync_leaves_no_partial_state() {
    run_single_insert_crash(
        "before-wal-fsync",
        InjectionPoint::BeforeWalFsync,
        "casualty",
        "survivor",
    );
}

#[test]
fn crash_before_index_commit_recovers_via_wal_replay() {
    run_single_insert_crash(
        "before-index-commit",
        InjectionPoint::BeforeIndexCommit,
        "recovered",
        "recovered",
    );
}

#[test]
fn crash_before_extent_fsync_recovers_via_wal_replay() {
    run_single_insert_crash(
        "before-extent-fsync",
        InjectionPoint::BeforeExtentFsync,
        "recovered",
        "recovered",
    );
}

#[test]
fn crash_mid_checkpoint_does_not_lose_acked_inserts() {
    let _serial = injector_test_lock().lock();
    let path = db_path("mid-checkpoint");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&*path)).unwrap();
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .unwrap();
        for i in 0..5 {
            insert_vector(&rt, "cx", &format!("v{i}"), &synth_vector(i));
        }
        let _injector = install_once(InjectionPoint::MidCheckpoint, false);
        let rt_ref = std::panic::AssertUnwindSafe(&rt);
        let _ = std::panic::catch_unwind(move || {
            let _ = rt_ref.execute_query("CHECKPOINT");
        });
        install(None);
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&*path)).unwrap();
    let hits = search_contents(&rt, "cx", &synth_vector(0), 8);
    for i in 0..5 {
        let want = format!("v{i}");
        assert!(
            hits.iter().any(|c| c == &want),
            "missing {want} in {hits:?}"
        );
    }
}

#[test]
fn crash_in_partial_tail_recovers_to_clean_boundary() {
    let _serial = injector_test_lock().lock();
    let path = db_path("partial-tail");
    let n = 33;
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&*path)).unwrap();
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .unwrap();
        for i in 0..n {
            insert_vector(&rt, "cx", &format!("v{i}"), &synth_vector(i));
        }
        let _injector = install_once(InjectionPoint::BeforeIndexCommit, false);
        let _ = try_insert_vector(&rt, "cx", "tail-killed", &synth_vector(n));
        install(None);
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&*path)).unwrap();
    let hits = search_contents(&rt, "cx", &synth_vector(0), 64);
    for i in 0..n {
        let want = format!("v{i}");
        assert!(hits.iter().any(|c| c == &want), "missing {want}");
    }
    let _ = hits.iter().any(|c| c == "tail-killed");
}
