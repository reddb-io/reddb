//! Does a DROP beside writers of the same collection stop the whole server? Not for main.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::*;

const ROUNDS: u64 = 60;

/// name, create, drop, write
type Case = (&'static str, &'static str, &'static str, fn(u64) -> String);

const CASES: &[Case] = &[
    (
        "table-drop",
        "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
        "DROP TABLE d",
        |k| table(k),
    ),
    (
        "table-drop-collection",
        "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
        "DROP COLLECTION d",
        |k| table(k),
    ),
    (
        "table-truncate",
        "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
        "TRUNCATE TABLE d;DROP TABLE d",
        |k| table(k),
    ),
    (
        "table-alter",
        "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
        "ALTER TABLE d ADD COLUMN w INT DEFAULT 1;ALTER TABLE d DROP COLUMN w;DROP TABLE d",
        |k| table(k),
    ),
    (
        "document-drop",
        "CREATE DOCUMENT d",
        "DROP DOCUMENT d",
        |k| document(k),
    ),
    (
        "document-drop-collection",
        "CREATE DOCUMENT d",
        "DROP COLLECTION d",
        |k| document(k),
    ),
    ("kv-drop", "CREATE KV d", "DROP KV d", |k| match k % 3 {
        0 => format!("DELETE FROM d WHERE key = 'k{}'", k % 40),
        _ => format!("KV PUT d.k{} = 'x'", k % 40),
    }),
    ("graph-drop", "CREATE GRAPH d", "DROP GRAPH d", |k| {
        match k % 3 {
            0 => format!("DELETE FROM d WHERE name = 'n{}'", k % 40),
            _ => format!(
                "INSERT INTO d NODE (label, name) VALUES ('p', 'n{}')",
                k % 40
            ),
        }
    }),
    (
        "vector-drop",
        "CREATE VECTOR d DIM 4",
        "DROP VECTOR d",
        |k| match k % 3 {
            0 => format!("DELETE FROM d WHERE content = 'n{}'", k % 40),
            _ => format!(
                "INSERT INTO d VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3, 0.4], 'n{}')",
                k % 40
            ),
        },
    ),
];

fn table(k: u64) -> String {
    let id = k % 40;
    match k % 4 {
        0 => format!("INSERT INTO d (id, v) VALUES ({id}, 'x')"),
        1 => format!("UPDATE d SET v = 'y' WHERE id = {id}"),
        2 => format!("UPDATE d SET v = 'z' WHERE id IN ({id}, {})", id + 1),
        _ => format!("DELETE FROM d WHERE id = {id}"),
    }
}

fn document(k: u64) -> String {
    let id = k % 40;
    match k % 3 {
        0 => format!(r#"INSERT INTO d DOCUMENT VALUES ({{"k":{id},"v":"x"}})"#),
        1 => format!("UPDATE d SET v = 'y' WHERE k = {id}"),
        _ => format!("DELETE FROM d WHERE k = {id}"),
    }
}

#[test]
#[ignore = "run by hand"]
fn drop_order() {
    let wanted = std::env::var("CASE").expect("CASE");
    let &(name, create, end, write) = CASES.iter().find(|c| c.0 == wanted).expect("case");
    let directory = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(directory.path().join("d.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let runtime = RedDBRuntime::with_options(options).expect("open");
    runtime
        .execute_query("CREATE TABLE a (id BIGINT PRIMARY KEY, v TEXT)")
        .expect("create a");
    let stop = Arc::new(AtomicBool::new(false));
    let good = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(parking_lot::Mutex::new(std::collections::BTreeMap::<
        String,
        u64,
    >::new()));
    for writer in 0..4_u64 {
        let (runtime, stop, good, errors) = (
            runtime.clone(),
            Arc::clone(&stop),
            Arc::clone(&good),
            Arc::clone(&errors),
        );
        std::thread::Builder::new()
            .name(format!("writer{writer}"))
            .spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(1_000 + writer);
                let mut k = writer * 7;
                while !stop.load(Relaxed) {
                    k += 1;
                    match runtime.execute_query(&write(k)) {
                        Ok(_) => {
                            good.fetch_add(1, Relaxed);
                        }
                        Err(error) => {
                            let short: String = error
                                .to_string()
                                .chars()
                                .filter(|c| !c.is_ascii_digit())
                                .take(70)
                                .collect();
                            *errors.lock().entry(short).or_default() += 1;
                        }
                    }
                }
            })
            .expect("writer");
    }
    let (sender, receiver) = mpsc::channel();
    {
        let runtime = runtime.clone();
        std::thread::Builder::new()
            .name("dropper".into())
            .spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(2_000);
                for round in 0..ROUNDS {
                    for sql in std::iter::once(create)
                        .chain(std::iter::once(""))
                        .chain(end.split(';'))
                    {
                        if sql.is_empty() {
                            std::thread::sleep(Duration::from_millis(40));
                            continue;
                        }
                        if let Err(error) = runtime.execute_query(sql) {
                            println!("DROPS {name} | round {round} | {sql} | {error}");
                        }
                    }
                    // Another table must still take a row.
                    runtime
                        .execute_query(&format!("INSERT INTO a (id, v) VALUES ({round}, 'x')"))
                        .expect("insert into a");
                    sender.send(round).expect("send");
                }
            })
            .expect("dropper");
    }
    let start = Instant::now();
    let mut done = 0;
    while done < ROUNDS {
        match receiver.recv_timeout(Duration::from_secs(30)) {
            Ok(_) => done += 1,
            Err(_) => {
                println!(
                    "DROPS {name} | HANGS after {done} of {ROUNDS} rounds | {} writes",
                    good.load(Relaxed)
                );
                // Does a statement on another table still run?
                let (tell, told) = mpsc::channel();
                let runtime = runtime.clone();
                std::thread::spawn(move || {
                    let _ = tell.send(
                        runtime
                            .execute_query("INSERT INTO a (id, v) VALUES (999999, 'x')")
                            .is_ok(),
                    );
                });
                println!(
                    "DROPS {name} | INSERT into another table: {:?}",
                    told.recv_timeout(Duration::from_secs(10))
                );
                let trace = std::process::Command::new("sudo")
                    .args([
                        "gdb",
                        "-p",
                        &std::process::id().to_string(),
                        "-batch",
                        "-ex",
                        "thread apply all bt 30",
                    ])
                    .output();
                if let Ok(trace) = trace {
                    let _ = std::fs::write(format!("trace-{name}.txt"), trace.stdout);
                }
                std::process::exit(3);
            }
        }
    }
    stop.store(true, Relaxed);
    println!(
        "DROPS {name} | ends, {done} rounds in {:.1} s | {} writes | errors {:?}",
        start.elapsed().as_secs_f64(),
        good.load(Relaxed),
        errors.lock()
    );
}
