#[allow(dead_code)]
mod support;

use reddb::{RedDBOptions, RedDBRuntime};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn persistent_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

fn run_with_large_stack(name: &str, f: fn()) {
    std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(f)
        .expect("spawn materialized view atomic refresh test")
        .join()
        .expect("materialized view atomic refresh test panicked");
}

#[test]
fn refresh_writes_through_backing_collection_and_scrapes_live_count() {
    run_with_large_stack(
        "refresh-writes-through-backing-collection-and-scrapes-live-count",
        refresh_writes_through_backing_collection_and_scrapes_live_count_impl,
    );
}

fn refresh_writes_through_backing_collection_and_scrapes_live_count_impl() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
    exec(&rt, "CREATE TABLE orders (id INT, total INT, status TEXT)");
    exec(
        &rt,
        "INSERT INTO orders (id, total, status) VALUES \
           (1, 100, 'paid'), \
           (2, 200, 'paid'), \
           (3, 300, 'pending')",
    );
    exec(
        &rt,
        "CREATE MATERIALIZED VIEW paid_orders AS \
         SELECT id, total FROM orders WHERE status = 'paid'",
    );

    let pre = exec(&rt, "SELECT * FROM paid_orders");
    assert_eq!(pre.result.records.len(), 0);
    let pre_count = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "paid_orders")
        .expect("metadata before refresh")
        .current_row_count;
    assert_eq!(pre_count, 0, "live scrape: empty backing = 0 rows");

    exec(&rt, "REFRESH MATERIALIZED VIEW paid_orders");
    let post = exec(&rt, "SELECT * FROM paid_orders");
    assert_eq!(post.result.records.len(), 2);
    let post_count = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "paid_orders")
        .expect("metadata after refresh")
        .current_row_count;
    assert_eq!(
        post_count, 2,
        "live scrape reflects backing-collection count"
    );

    exec(
        &rt,
        "INSERT INTO orders (id, total, status) VALUES (4, 400, 'paid')",
    );
    exec(&rt, "REFRESH MATERIALIZED VIEW paid_orders");
    let next = exec(&rt, "SELECT * FROM paid_orders");
    assert_eq!(next.result.records.len(), 3);
    let next_count = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "paid_orders")
        .expect("metadata after 2nd refresh")
        .current_row_count;
    assert_eq!(next_count, 3);
}

#[test]
fn concurrent_reader_sees_old_or_new_never_partial() {
    run_with_large_stack(
        "concurrent-reader-sees-old-or-new-never-partial",
        concurrent_reader_sees_old_or_new_never_partial_impl,
    );
}

fn concurrent_reader_sees_old_or_new_never_partial_impl() {
    let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt"));
    exec(&rt, "CREATE TABLE src (id INT, flag INT)");
    let mut values = String::new();
    let initial: i32 = 250;
    for i in 0..initial {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!("({i}, 1)"));
    }
    exec(&rt, &format!("INSERT INTO src (id, flag) VALUES {values}"));
    exec(
        &rt,
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM src WHERE flag = 1",
    );
    exec(&rt, "REFRESH MATERIALIZED VIEW mv");
    let after_first = exec(&rt, "SELECT * FROM mv");
    assert_eq!(after_first.result.records.len(), initial as usize);

    let grow: i32 = 250;
    let mut values = String::new();
    for i in initial..(initial + grow) {
        if i > initial {
            values.push_str(", ");
        }
        values.push_str(&format!("({i}, 1)"));
    }
    exec(&rt, &format!("INSERT INTO src (id, flag) VALUES {values}"));

    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let rt = Arc::clone(&rt);
        let stop = Arc::clone(&stop);
        readers.push(std::thread::spawn(move || {
            let mut observations = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let r = rt.execute_query("SELECT * FROM mv").expect("select");
                observations.push(r.result.records.len());
            }
            observations
        }));
    }

    std::thread::sleep(Duration::from_millis(20));
    exec(&rt, "REFRESH MATERIALIZED VIEW mv");
    std::thread::sleep(Duration::from_millis(20));
    stop.store(true, Ordering::Relaxed);

    let allowed: [usize; 2] = [initial as usize, (initial + grow) as usize];
    let mut total_observations = 0usize;
    let mut saw_old = false;
    let mut saw_new = false;
    for reader in readers {
        let obs = reader.join().expect("reader joined");
        for v in &obs {
            assert!(
                allowed.contains(v),
                "reader observed partial state {v}; allowed = {allowed:?}"
            );
            if *v == allowed[0] {
                saw_old = true;
            }
            if *v == allowed[1] {
                saw_new = true;
            }
            total_observations += 1;
        }
    }
    assert!(total_observations > 0, "readers produced no observations");
    assert!(saw_new, "no reader observed the post-refresh state");
    let _ = saw_old;
}

#[test]
fn refresh_survives_clean_restart() {
    run_with_large_stack(
        "refresh-survives-clean-restart",
        refresh_survives_clean_restart_impl,
    );
}

fn refresh_survives_clean_restart_impl() {
    let path = persistent_path("mv_atomic_refresh_clean");

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("open");
        exec(&rt, "CREATE TABLE orders (id INT, status TEXT)");
        exec(
            &rt,
            "INSERT INTO orders (id, status) VALUES \
               (1, 'paid'), (2, 'paid'), (3, 'pending')",
        );
        exec(
            &rt,
            "CREATE MATERIALIZED VIEW paid_orders AS \
             SELECT id FROM orders WHERE status = 'paid'",
        );
        exec(&rt, "REFRESH MATERIALIZED VIEW paid_orders");
        let r = exec(&rt, "SELECT * FROM paid_orders");
        assert_eq!(r.result.records.len(), 2);
        rt.checkpoint().expect("checkpoint before restart");
    }

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("reopen");
        let r = exec(&rt, "SELECT * FROM paid_orders");
        assert_eq!(
            r.result.records.len(),
            2,
            "REFRESH must be durable across restart",
        );
        let count = rt
            .materialized_view_metadata()
            .into_iter()
            .find(|m| m.name == "paid_orders")
            .expect("metadata after reopen")
            .current_row_count;
        assert_eq!(count, 2, "scraped count survives reopen");
    }
}

#[test]
fn refresh_failure_leaves_prior_backing_intact() {
    run_with_large_stack(
        "refresh-failure-leaves-prior-backing-intact",
        refresh_failure_leaves_prior_backing_intact_impl,
    );
}

fn refresh_failure_leaves_prior_backing_intact_impl() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
    exec(&rt, "CREATE TABLE src (id INT)");
    exec(&rt, "INSERT INTO src (id) VALUES (1), (2), (3)");
    exec(&rt, "CREATE MATERIALIZED VIEW mv AS SELECT id FROM src");
    exec(&rt, "REFRESH MATERIALIZED VIEW mv");
    let before = exec(&rt, "SELECT * FROM mv");
    assert_eq!(before.result.records.len(), 3);

    exec(&rt, "DROP TABLE src");
    let result = rt.execute_query("REFRESH MATERIALIZED VIEW mv");
    assert!(result.is_err(), "refresh against missing source must error");

    let after = exec(&rt, "SELECT * FROM mv");
    assert_eq!(
        after.result.records.len(),
        3,
        "failed refresh must not partially mutate the backing collection"
    );
    let count = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "mv")
        .expect("metadata after failure")
        .current_row_count;
    assert_eq!(count, 3, "live scrape still reflects prior 3 rows");
}

#[test]
fn refresh_completes_within_reasonable_time_smoke() {
    run_with_large_stack(
        "refresh-completes-within-reasonable-time-smoke",
        refresh_completes_within_reasonable_time_smoke_impl,
    );
}

fn refresh_completes_within_reasonable_time_smoke_impl() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
    exec(&rt, "CREATE TABLE src (id INT)");
    let mut values = String::new();
    for i in 0..500 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!("({i})"));
    }
    exec(&rt, &format!("INSERT INTO src (id) VALUES {values}"));
    exec(&rt, "CREATE MATERIALIZED VIEW mv AS SELECT id FROM src");

    let started = Instant::now();
    exec(&rt, "REFRESH MATERIALIZED VIEW mv");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "REFRESH on 500 rows took {elapsed:?}; expected well under 5s"
    );
    let r = exec(&rt, "SELECT * FROM mv");
    assert_eq!(r.result.records.len(), 500);
}
