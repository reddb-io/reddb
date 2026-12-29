#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use reddb::application::ExecuteQueryInput;
use reddb::{RedDBOptions, RedDBRuntime};

fn temp_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn exec(query: &RedDBRuntime, sql: &str) {
    query
        .execute(ExecuteQueryInput {
            query: sql.to_string(),
        })
        .unwrap_or_else(|err| panic!("query should succeed: {sql}\nerror: {err:?}"));
}

#[test]
fn catalog_and_readiness_stay_responsive_during_large_reapply() {
    let path = temp_path("responsive");

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("open store");

    {
        let query = &rt;
        for c in 0..8 {
            exec(&query, &format!("CREATE TABLE seed_{c} (id INT, val TEXT)"));
            for r in 0..200 {
                exec(
                    &query,
                    &format!("INSERT INTO seed_{c} (id, val) VALUES ({r}, 'v{r}')"),
                );
            }
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicU64::new(0));

    let writer = {
        let rt = rt.clone();
        let stop = stop.clone();
        let writes = writes.clone();
        thread::spawn(move || {
            let query = &rt;
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let _ = query.execute(ExecuteQueryInput {
                    query: format!("CREATE TABLE reapply_{n} (id INT, val TEXT)"),
                });
                for r in 0..50 {
                    let _ = query.execute(ExecuteQueryInput {
                        query: format!("INSERT INTO reapply_{n} (id, val) VALUES ({r}, 'x{r}')"),
                    });
                }
                n += 1;
                writes.store(n, Ordering::Relaxed);
            }
        })
    };

    let db = rt.db();
    let per_call_budget = Duration::from_secs(5);
    let mut max_latency = Duration::ZERO;
    let mut iterations = 0u64;
    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline {
        let started = Instant::now();
        let snapshot = reddb::catalog::snapshot_store("responsive", db.store().as_ref(), None);
        let _health = db.health();
        let elapsed = started.elapsed();
        max_latency = max_latency.max(elapsed);

        assert!(
            !snapshot.collections.is_empty(),
            "catalog snapshot should observe the seeded collections"
        );
        assert!(
            elapsed < per_call_budget,
            "catalog/readiness call wedged under apply load: took {elapsed:?} \
             (budget {per_call_budget:?}, max so far {max_latency:?})"
        );
        iterations += 1;
    }

    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread should join");

    assert!(
        iterations >= 5,
        "expected several responsive catalog/readiness reads under load, got {iterations}"
    );
    assert!(
        writes.load(Ordering::Relaxed) >= 1,
        "writer should have made apply progress while reads ran — \
         confirms reads and writes interleaved rather than serialising"
    );

    drop(rt);
}
