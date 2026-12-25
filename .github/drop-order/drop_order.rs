//! Does a DROP beside writers of the same collection stop the whole server? Not for main.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::*;
use crate::application::entity::{CreateDocumentInput, DeleteEntityInput};
use crate::application::ports::RuntimeEntityPort;
use crate::storage::EntityId;

const ROUNDS: u64 = 60;

/// Calls of HTTP and gRPC on one row, cascades and VACUUM: none of them takes
/// the statement lock of the collection it writes.
type Case = (
    &'static str,
    &'static str,
    &'static str,
    fn(&RedDBRuntime, u64) -> Result<(), String>,
);

fn sql(runtime: &RedDBRuntime, text: &str) -> Result<(), String> {
    match runtime.execute_query(text) {
        Ok(_) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

fn delete_one(runtime: &RedDBRuntime, k: u64) -> Result<(), String> {
    let Some(rows) = runtime.db().store().get_collection("d") else {
        return Err("no collection".into());
    };
    let ids: Vec<EntityId> = rows.query_all(|_| true).iter().map(|e| e.id).collect();
    let Some(id) = ids.get(k as usize % ids.len().max(1)) else {
        return Err("no row".into());
    };
    let input = DeleteEntityInput {
        collection: "d".into(),
        id: *id,
    };
    runtime
        .delete_entity(input)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn document(runtime: &RedDBRuntime, k: u64) -> Result<(), String> {
    if k % 2 == 0 {
        return delete_one(runtime, k);
    }
    let input = CreateDocumentInput {
        collection: "d".into(),
        body: crate::json::json!({"k": (k % 40) as i64}),
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    };
    runtime
        .create_document(input)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn row(runtime: &RedDBRuntime, k: u64) -> Result<(), String> {
    if k % 2 == 0 {
        return delete_one(runtime, k);
    }
    sql(
        runtime,
        &format!("INSERT INTO d (id, v) VALUES ({}, 'x')", k % 400),
    )
}

fn cascade(runtime: &RedDBRuntime, k: u64) -> Result<(), String> {
    let id = k % 40;
    match k % 3 {
        0 => sql(runtime, &format!("INSERT INTO p (id) VALUES ({id})")),
        1 => sql(
            runtime,
            &format!("INSERT INTO d (id, up) VALUES ({k}, {id})"),
        ),
        _ => sql(runtime, &format!("DELETE FROM p WHERE id = {id}")),
    }
}

fn statements(runtime: &RedDBRuntime, k: u64) -> Result<(), String> {
    let id = k % 40;
    match k % 5 {
        0 => sql(runtime, "VACUUM d"),
        1 => sql(
            runtime,
            &format!("INSERT INTO d (id, v) VALUES ({id}, 'x')"),
        ),
        2 => sql(runtime, &format!("UPDATE d SET v = 'y' WHERE id = {id}")),
        3 => sql(
            runtime,
            &format!("UPDATE d SET v = 'z' WHERE id IN ({id}, {})", id + 1),
        ),
        _ => sql(runtime, &format!("DELETE FROM d WHERE id = {id}")),
    }
}

const TABLE: &str = "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)";
const CHILD: &str = "CREATE TABLE IF NOT EXISTS p (id BIGINT PRIMARY KEY);CREATE TABLE d (id BIGINT PRIMARY KEY, up BIGINT, FOREIGN KEY (up) REFERENCES p (id) ON DELETE CASCADE)";
const INDEX: &str = "CREATE INDEX d_i ON d (v) USING BTREE;DROP INDEX d_i ON d;CREATE INDEX d_i ON d (v) USING HASH;DROP TABLE d";

const CASES: &[Case] = &[
    (
        "call-document-drop",
        "CREATE DOCUMENT d",
        "DROP DOCUMENT d",
        document,
    ),
    (
        "call-document-drop-collection",
        "CREATE DOCUMENT d",
        "DROP COLLECTION d",
        document,
    ),
    ("call-row-drop", TABLE, "DROP TABLE d", row),
    (
        "call-row-truncate",
        TABLE,
        "TRUNCATE TABLE d;DROP TABLE d",
        row,
    ),
    ("call-row-index", TABLE, INDEX, row),
    (
        "call-row-alter",
        TABLE,
        "ALTER TABLE d ENABLE TENANCY ON (v);ALTER TABLE d DISABLE TENANCY;DROP TABLE d",
        row,
    ),
    ("cascade-drop", CHILD, "DROP TABLE d", cascade),
    (
        "cascade-index",
        CHILD,
        "CREATE INDEX d_i ON d (up) USING BTREE;DROP INDEX d_i ON d;DROP TABLE d",
        cascade,
    ),
    ("vacuum", TABLE, INDEX, statements),
];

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
                    match write(&runtime, k) {
                        Ok(_) => {
                            good.fetch_add(1, Relaxed);
                        }
                        Err(error) => {
                            let short: String = error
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
                    for sql in create
                        .split(';')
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
