//! Temporary: how long does `DROP COLUMN` keep other statements waiting?
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn exec(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(80)]));
}

/// Run a statement again and again until `done`, and tell the longest waits.
fn again(
    runtime: &RedDBRuntime,
    begin: Instant,
    done: &AtomicBool,
    connection: u64,
    name: &str,
    sql: impl Fn(u64) -> String,
) {
    set_current_connection_id(connection);
    let (mut waits, mut failed, mut runs) = (Vec::new(), 0, 0);
    while !done.load(Ordering::Relaxed) {
        let start = Instant::now();
        if let Err(error) = runtime.execute_query(&sql(runs)) {
            failed += 1;
            if failed < 4 {
                println!("RESULT {name}: {error}");
            }
        }
        waits.push((start.elapsed(), begin.elapsed()));
        runs += 1;
    }
    waits.sort();
    waits.reverse();
    let over = |ms| {
        waits
            .iter()
            .filter(|(took, _)| *took > Duration::from_millis(ms))
            .count()
    };
    let longest: Vec<_> = waits
        .iter()
        .take(6)
        .map(|(took, at)| format!("{} ms at {:.1} s", took.as_millis(), at.as_secs_f64()))
        .collect();
    println!(
        "RESULT {name}: {runs} runs, {:.0} each s, {failed} failed, middle {:?}, 99% {:?}, over 100/200/500 ms: {}/{}/{}, longest {longest:?}",
        runs as f64 / begin.elapsed().as_secs_f64(),
        waits[waits.len() / 2].0,
        waits[waits.len() / 100].0,
        over(100),
        over(200),
        over(500),
    );
}

#[test]
fn a_million_rows() {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(std::io::stdout)
        .init();
    let directory = tempfile::tempdir().unwrap();
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("t.rdb")))
            .unwrap();
    exec(
        &runtime,
        "CREATE TABLE t (id INT PRIMARY KEY, phone TEXT, name TEXT)",
    );
    exec(&runtime, "CREATE INDEX by_name ON t (name)");
    exec(&runtime, "CREATE TABLE other (id INT)");
    for block in 0..1_000 {
        let rows: Vec<_> = (0..1_000)
            .map(|i| block * 1_000 + i)
            .map(|id| format!("({id}, '+55 11 9{id:08}', 'name {id}')"))
            .collect();
        exec(
            &runtime,
            &format!("INSERT INTO t (id, phone, name) VALUES {}", rows.join(", ")),
        );
    }
    // The updates change as many rows, in blocks of the same size, with
    // ordinary statements: what they show is not the work of DROP COLUMN.
    let parts = ["", "ALTER TABLE t DROP COLUMN phone", ""];
    for (part, sql) in parts.into_iter().enumerate() {
        let start = Instant::now();
        runtime.checkpoint().unwrap();
        println!(
            "RESULT ---- {part}: {sql:?} (checkpoint before: {:?})",
            start.elapsed()
        );
        std::thread::sleep(Duration::from_secs(5));
        let done = AtomicBool::new(false);
        println!("RESULT begin {part}");
        let begin = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                again(&runtime, begin, &done, 61, "inserts", |run| {
                    format!("INSERT INTO t (id, name) VALUES (2{part}{run:07}, 'late')")
                })
            });
            scope.spawn(|| {
                again(&runtime, begin, &done, 62, "updates", |run| {
                    format!("UPDATE t SET name = 'new' WHERE id = {run}")
                })
            });
            scope.spawn(|| {
                again(&runtime, begin, &done, 63, "reads", |run| {
                    format!("SELECT name FROM t WHERE id = {}", run % 1_000_000)
                })
            });
            scope.spawn(|| {
                again(
                    &runtime,
                    begin,
                    &done,
                    64,
                    "inserts into another table",
                    |run| format!("INSERT INTO other (id) VALUES ({run})"),
                )
            });
            set_current_connection_id(53);
            let start = Instant::now();
            let answer = if sql.is_empty() {
                std::thread::sleep(Duration::from_secs(20));
                runtime.execute_query("SELECT 1 AS x")
            } else if sql.starts_with("updates") {
                for block in (0..1_000).rev() {
                    let ids: Vec<_> = (0..1_000)
                        .map(|i| (block * 1_000 + i).to_string())
                        .collect();
                    let sql = format!("UPDATE t SET phone = 'x' WHERE id IN ({})", ids.join(", "));
                    while let Err(error) = runtime.execute_query(&sql) {
                        println!("RESULT again {block}: {error}");
                    }
                }
                runtime.execute_query("SELECT 1 AS x")
            } else {
                runtime.execute_query(sql)
            };
            println!(
                "RESULT whole {:?}: {:?}",
                start.elapsed(),
                answer.map(|_| ()).map_err(|e| e.to_string())
            );
            done.store(true, Ordering::Relaxed);
        });
    }
    let answer = runtime.execute_query("SELECT COUNT(*) AS n FROM t WHERE phone IS NOT NULL");
    println!("RESULT left {:?}", answer.unwrap().result.records);
}
