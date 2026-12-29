#![cfg(feature = "turbo-crash-inject")]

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

impl From<&TempDb> for std::path::PathBuf {
    fn from(value: &TempDb) -> std::path::PathBuf {
        value.path.clone()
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

struct PanicOnce {
    target: InjectionPoint,
    fired: std::sync::atomic::AtomicBool,
}

impl TurboCrashInjector for PanicOnce {
    fn before(&self, point: InjectionPoint) {
        if point != self.target {
            return;
        }
        if self
            .fired
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_ok()
        {
            panic!("turbo-crash-inject: simulated crash at {:?}", point);
        }
    }
}

fn insert_vector(rt: &RedDBRuntime, collection: &str, content: &str, vector: &[f32]) {
    let lit = vector
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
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
    let lit = vector
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "INSERT INTO {collection} VECTOR (embedding, content) VALUES ([{lit}], '{content}')"
    );
    let rt_ref = std::panic::AssertUnwindSafe(rt);
    std::panic::catch_unwind(move || {
        let _ = rt_ref.execute_query(&sql);
    })
}

fn synth_vector(i: usize) -> Vec<f32> {
    let axis = i % 8;
    let off = ((i / 8) as f32) * 0.05;
    let mut v = vec![off; 8];
    v[axis] = 1.0 + (i as f32) * 0.001;
    v
}

fn search_contents(rt: &RedDBRuntime, collection: &str, query: &[f32], k: usize) -> Vec<String> {
    let lit = query
        .iter()
        .map(|v| format!("{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    let hits = rt
        .execute_query(&format!(
            "VECTOR SEARCH {collection} SIMILAR TO [{lit}] LIMIT {k}"
        ))
        .expect("search");
    hits.result
        .records
        .iter()
        .filter_map(|r| match r.get("content") {
            Some(reddb_types::Value::Text(s)) => Some(s.to_string()),
            _ => None,
        })
        .collect()
}

fn install_panic_injector(point: InjectionPoint) -> Arc<PanicOnce> {
    let injector = Arc::new(PanicOnce {
        target: point,
        fired: std::sync::atomic::AtomicBool::new(false),
    });
    install(Some(injector.clone() as Arc<dyn TurboCrashInjector>));
    injector
}

#[test]
fn crash_before_index_commit_recovers_via_wal_replay() {
    let _serial = injector_test_lock().lock();
    let path = db_path("before-index-commit");

    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("boot persistent");
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .expect("create");
        insert_vector(&rt, "cx", "survivor", &synth_vector(0));

        let _injector = install_panic_injector(InjectionPoint::BeforeIndexCommit);
        let _ = try_insert_vector(&rt, "cx", "recovered", &synth_vector(1));
        install(None);
    }

    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen persistent");
    let hits = search_contents(&rt, "cx", &synth_vector(1), 5);
    assert!(
        hits.iter().any(|c| c == "recovered"),
        "INSERT WAL-fsync'd before crash must be recovered: {hits:?}"
    );
}

#[test]
fn crash_mid_checkpoint_does_not_lose_acked_inserts() {
    let _serial = injector_test_lock().lock();
    let path = db_path("mid-checkpoint");

    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("boot persistent");
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .expect("create");
        for i in 0..5 {
            insert_vector(&rt, "cx", &format!("v{i}"), &synth_vector(i));
        }
        let _injector = install_panic_injector(InjectionPoint::MidCheckpoint);
        let rt_ref = std::panic::AssertUnwindSafe(&rt);
        let _ = std::panic::catch_unwind(move || {
            let _ = rt_ref.execute_query("CHECKPOINT");
        });
        install(None);
    }

    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen persistent");
    let hits = search_contents(&rt, "cx", &synth_vector(0), 8);
    for i in 0..5 {
        let want = format!("v{i}");
        assert!(
            hits.iter().any(|c| c == &want),
            "INSERT acked before checkpoint must survive ({want}): {hits:?}"
        );
    }
}

#[test]
fn crash_in_partial_tail_recovers_to_clean_boundary() {
    let _serial = injector_test_lock().lock();
    let path = db_path("partial-tail");
    let n = 33;

    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("boot persistent");
        rt.execute_query("CREATE COLLECTION cx KIND vector.turbo DIM 8 METRIC cosine")
            .expect("create");
        for i in 0..n {
            insert_vector(&rt, "cx", &format!("v{i}"), &synth_vector(i));
        }
        let _injector = install_panic_injector(InjectionPoint::BeforeIndexCommit);
        let _ = try_insert_vector(&rt, "cx", "tail-killed", &synth_vector(n));
        install(None);
    }

    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen persistent");
    let hits = search_contents(&rt, "cx", &synth_vector(0), 64);
    for i in 0..n {
        let want = format!("v{i}");
        assert!(
            hits.iter().any(|c| c == &want),
            "pre-tail INSERT must survive ({want})"
        );
    }
    let killed_present = hits.iter().any(|c| c == "tail-killed");
    if killed_present {}
}
