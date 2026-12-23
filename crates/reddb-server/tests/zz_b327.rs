use reddb_server::{RedDBOptions, RedDBRuntime};
use std::time::Instant;

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime.execute_query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

#[test]
fn speed() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, val INT, long_name INT)");
    run(&runtime, "CREATE TABLE other (o_id INT, note TEXT)");
    for i in 0..1000 {
        run(&runtime, &format!("INSERT INTO t (id, val, long_name) VALUES ({i}, {i}, {i})"));
    }
    for (name, read) in [
        ("filter", "SELECT id, val FROM t WHERE val = 2"),
        ("underscore", "SELECT id, long_name FROM t WHERE long_name = 2"),
        ("count", "SELECT COUNT(*) AS n FROM t WHERE val > 990 AND val < 995"),
    ] {
        for _ in 0..50 {
            run(&runtime, read);
        }
        let hits = runtime.result_cache_metrics().0;
        let start = Instant::now();
        for _ in 0..100_000 {
            run(&runtime, read);
        }
        let ns = start.elapsed().as_nanos() / 100_000;
        println!("SPEED {name} hit {ns} ns, hits {}", runtime.result_cache_metrics().0 - hits);
        let hits = runtime.result_cache_metrics().0;
        let mut spent = std::time::Duration::ZERO;
        for i in 0..3000 {
            run(&runtime, &format!("INSERT INTO other (o_id, note) VALUES ({i}, 'x')"));
            let start = Instant::now();
            run(&runtime, read);
            spent += start.elapsed();
        }
        println!("SPEED {name} after a write elsewhere {} ns, hits {}", spent.as_nanos() / 3000, runtime.result_cache_metrics().0 - hits);
    }
}
