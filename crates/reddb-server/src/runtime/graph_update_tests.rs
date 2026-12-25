//! `UPDATE`s of nodes and edges beside each other (B-1062). A graph without old
//! versions writes a node over as a whole.
use super::mvcc::set_current_connection_id;
use super::RedDBRuntime;
use reddb_types::Value;
use std::sync::{mpsc, Arc, Barrier};
use std::time::{Duration, Instant};

const ROUNDS: i64 = 300;

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    runtime
        .execute_query(sql)
        .map(|answer| answer.affected_rows)
        .map_err(|error| error.to_string())
}

fn field(runtime: &RedDBRuntime, label: &str, name: &str) -> i64 {
    let sql = format!("SELECT {name} FROM g WHERE label = '{label}'");
    set_current_connection_id(9);
    let answer = runtime.execute_query(&sql).expect(&sql);
    let records = &answer.result.records;
    assert_eq!(records.len(), 1, "{sql}");
    match records[0].get(name) {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    }
}

/// Two nodes and an edge, each with the fields `a`, `b` and `base`.
fn graph(directory: &tempfile::TempDir, keeps_versions: bool) -> Arc<RedDBRuntime> {
    let options =
        crate::RedDBOptions::persistent(directory.path().join("graph.rdb")).with_auto_checkpoint(0);
    let runtime = Arc::new(RedDBRuntime::with_options(options).expect("runtime"));
    on(&runtime, 1, "CREATE GRAPH g").expect("graph");
    if keeps_versions {
        runtime.vcs_set_versioned("g", true).expect("versions");
    }
    let keeps = runtime.update_keeps_old_version("g").expect("graph");
    assert_eq!(keeps, keeps_versions);
    for sql in [
        "INSERT INTO g NODE (label, a, b, base) VALUES ('node', 0, 0, 1)",
        "INSERT INTO g NODE (label, a, b, base) VALUES ('other', 0, 0, 1)",
        "INSERT INTO g EDGE (from, to, label, a, b, base) VALUES ('node', 'other', 'edge', 0, 0, 1)",
    ] {
        on(&runtime, 1, sql).expect(sql);
    }
    runtime
}

#[test]
fn two_updates_of_one_node_or_edge_keep_both_changes() {
    let mut wrong = Vec::new();
    for keeps_versions in [false, true] {
        for (target, label) in [("NODES", "node"), ("EDGES", "edge")] {
            for computed in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = graph(&directory, keeps_versions);
                let start = Arc::new(Barrier::new(3));
                let (answer, answers) = mpsc::channel();
                let threads: Vec<_> = [("a", 1), ("b", 2)]
                    .into_iter()
                    .map(|(name, client)| {
                        let (runtime, start) = (Arc::clone(&runtime), Arc::clone(&start));
                        let answer = answer.clone();
                        std::thread::spawn(move || {
                            for round in 1..=ROUNDS {
                                let value = if computed {
                                    format!("base + {}", round - 1)
                                } else {
                                    round.to_string()
                                };
                                let sql = format!(
                                    "UPDATE g {target} SET {name} = {value} WHERE label = '{label}'"
                                );
                                start.wait();
                                let changed = on(&runtime, client, &sql);
                                answer.send((name, changed)).expect("the test reads");
                            }
                        })
                    })
                    .collect();
                let (mut lost, mut refused, mut reason) = (0, 0, String::new());
                for round in 1..=ROUNDS {
                    start.wait();
                    // Both have ended when both answers are here.
                    let both = [(); 2].map(|()| answers.recv().expect("answer"));
                    for (name, changed) in both {
                        match changed {
                            Ok(rows) => {
                                assert_eq!(rows, 1, "{target} {name}");
                                lost += i64::from(field(&runtime, label, name) != round);
                            }
                            Err(error) => {
                                refused += 1;
                                reason = error;
                            }
                        }
                    }
                }
                for thread in threads {
                    thread.join().expect("thread");
                }
                let what =
                    format!("{target}, keeps versions {keeps_versions}, computed {computed}");
                let of = 2 * ROUNDS;
                println!("{what}: {lost} of {of} lost, {refused} refused {reason}");
                if lost > 0 {
                    wrong.push(format!("{what}: {lost} of {of}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "lost changes: {wrong:#?}");
}

/// One client after the other: each statement works on what the last one left.
#[test]
fn a_node_or_edge_counts_on_from_its_last_value() {
    let mut wrong = Vec::new();
    for keeps_versions in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = graph(&directory, keeps_versions);
        for (target, label) in [("NODES", "node"), ("EDGES", "edge")] {
            let sql = format!("UPDATE g {target} SET a = a + 1 WHERE label = '{label}'");
            let answers: Vec<_> = (0..4).map(|n| on(&runtime, 1 + n % 2, &sql)).collect();
            let last = field(&runtime, label, "a");
            println!(
                "{target}, keeps versions {keeps_versions}: 4 times + 1 is {last}, {answers:?}"
            );
            if last != 4 || answers.iter().any(|answer| *answer != Ok(1)) {
                wrong.push(format!("{target}, keeps versions {keeps_versions}: {last}"));
            }
        }
    }
    assert!(wrong.is_empty(), "wrong counts: {wrong:#?}");
}

/// Clients that change many nodes, found in different orders, beside clients
/// that change one: nobody waits for ever, and every last change is there.
#[test]
fn updates_of_many_nodes_do_not_wait_for_each_other_for_ever() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = graph(&directory, false);
    for n in 0..40 {
        let sql = format!("INSERT INTO g NODE (label, a, b, n) VALUES ('many-{n}', 0, 0, {n})");
        on(&runtime, 1, &sql).expect(&sql);
    }
    let (done, is_done) = mpsc::channel();
    let clients = [
        "SET a = {} WHERE n >= 0 ORDER BY n ASC LIMIT 40",
        "SET b = {} WHERE n >= 0 ORDER BY n DESC LIMIT 40",
        "SET c = c + 1 WHERE n >= 0",
        "SET d = {} WHERE label = 'many-7'",
        "SET e = {} WHERE label = 'many-7'",
    ];
    on(&runtime, 1, "UPDATE g NODES SET c = 0 WHERE n >= 0").expect("start value");
    for (client, change) in (1..).zip(clients) {
        let (runtime, done) = (Arc::clone(&runtime), done.clone());
        std::thread::spawn(move || {
            let wrong: Vec<_> = (1..=100)
                .filter_map(|round: i64| {
                    let change = change.replace("{}", &round.to_string());
                    let sql = format!("UPDATE g NODES {change}");
                    on(&runtime, client, &sql).err()
                })
                .collect();
            let _ = done.send((change, wrong));
        });
    }
    let until = Instant::now() + Duration::from_secs(120);
    for ended in 0..clients.len() {
        let left = until.saturating_duration_since(Instant::now());
        let Ok((change, wrong)) = is_done.recv_timeout(left) else {
            panic!("only {ended} of {} clients have ended", clients.len());
        };
        assert!(
            wrong.is_empty(),
            "{change}: {} of 100: {:?}",
            wrong.len(),
            wrong[0]
        );
    }
    for label in ["many-0", "many-7", "many-39"] {
        for name in ["a", "b", "c"] {
            assert_eq!(field(&runtime, label, name), 100, "{label}, {name}");
        }
    }
    for name in ["d", "e"] {
        assert_eq!(field(&runtime, "many-7", name), 100, "{name}");
    }
}

/// Prints one number, to compare two builds. It proves nothing by itself.
#[test]
#[ignore = "a measurement, started by hand"]
fn speed_of_updates_of_one_node_by_one_client() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = graph(&directory, false);
    let update = |round: u32| {
        let sql = format!("UPDATE g NODES SET a = {round} WHERE label = 'node'");
        on(&runtime, 1, &sql).expect("UPDATE");
    };
    (0..500).for_each(update);
    let start = Instant::now();
    (0..4000).for_each(update);
    let each = start.elapsed().as_secs_f64() * 1e6 / 4000.0;
    println!("SPEED one node, one client: {each:.1} us for one UPDATE");
}
