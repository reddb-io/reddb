//! What does the end of a transaction cost by the size of its table? Not for main.
use super::*;
use std::time::Instant;

fn micros(runtime: &RedDBRuntime, sql: &str) -> f64 {
    let start = Instant::now();
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    start.elapsed().as_secs_f64() * 1e6
}

fn median(mut all: Vec<f64>) -> f64 {
    all.sort_by(f64::total_cmp);
    all[all.len() / 2]
}

#[test]
#[ignore = "run by hand"]
fn commit_times() {
    let arm = std::env::var("ARM").unwrap_or_default();
    let rows: u64 = std::env::var("ROWS").unwrap().parse().unwrap();
    let rounds: u64 = std::env::var("ROUNDS").unwrap().parse().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("d.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
        .with_memory_budget(4 << 30);
    let runtime = RedDBRuntime::with_options(options).unwrap();
    crate::runtime::mvcc::set_current_connection_id(1);
    micros(
        &runtime,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL, note TEXT NOT NULL)",
    );
    for start in (0..rows).step_by(1000) {
        let values: Vec<String> = (start..(start + 1000).min(rows))
            .map(|id| format!("({id}, 1, 'note {id}')"))
            .collect();
        micros(
            &runtime,
            &format!("INSERT INTO t (id, amount, note) VALUES {}", values.join(",")),
        );
    }
    // Without a checkpoint the rows stay in memory, as on a primary (B-880).
    if std::env::var_os("SAVED").is_some() {
        runtime.checkpoint().unwrap();
    }
    let mut id = 7;
    let mut next = || {
        id = (id + 7919) % rows;
        id
    };
    let cases: [(&str, &[&str]); 7] = [
        ("update", &["BEGIN", "U", "COMMIT"]),
        ("delete", &["BEGIN", "D", "COMMIT"]),
        ("insert", &["BEGIN", "I", "COMMIT"]),
        ("rollback", &["BEGIN", "U", "ROLLBACK"]),
        (
            "savepoint",
            &["BEGIN", "U", "SAVEPOINT s", "U", "ROLLBACK TO SAVEPOINT s", "COMMIT"],
        ),
        ("release", &["BEGIN", "SAVEPOINT s", "U", "RELEASE SAVEPOINT s", "COMMIT"]),
        ("autocommit", &["U"]),
    ];
    let mut new = rows;
    for (name, steps) in cases {
        let mut times = vec![Vec::new(); steps.len() + 1];
        for _ in 0..rounds {
            let mut total = 0.0;
            for (index, step) in steps.iter().enumerate() {
                let sql = match *step {
                    "U" => format!("UPDATE t SET amount = 2 WHERE id = {}", next()),
                    "D" => format!("DELETE FROM t WHERE id = {}", next()),
                    "I" => {
                        new += 1;
                        format!("INSERT INTO t (id, amount, note) VALUES ({new}, 1, 'n')")
                    }
                    other => other.to_string(),
                };
                let time = micros(&runtime, &sql);
                times[index].push(time);
                total += time;
            }
            times[steps.len()].push(total);
        }
        let parts: Vec<String> = steps
            .iter()
            .copied()
            .chain(["all"])
            .zip(times)
            .map(|(step, times)| format!("{step}={:.0}", median(times)))
            .collect();
        println!("TIMES {arm} rows={rows} {name}: {}", parts.join(" "));
    }
}
