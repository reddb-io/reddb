//! Who waits for the disk with the lock of the whole store held. Not for main.
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use super::*;

const SPACE: u64 = 1_000_000;
const TIME: Duration = Duration::from_millis(1_500);

struct Kind {
    name: &'static str,
    setup: fn(u64) -> Vec<String>,
    /// The rows a client needs before it starts.
    fill: Option<fn(u64, u64) -> String>,
    statement: fn(u64, u64) -> String,
}

const TABLE: fn(u64) -> Vec<String> = |t| {
    vec![format!(
        "CREATE TABLE b{t} (id BIGINT PRIMARY KEY, val TEXT)"
    )]
};
const TEXT_TABLE: fn(u64) -> Vec<String> =
    |t| vec![format!("CREATE TABLE b{t} (id TEXT PRIMARY KEY, val TEXT)")];
const DOCUMENTS: fn(u64) -> Vec<String> = |t| {
    vec![
        format!("CREATE DOCUMENT b{t}"),
        format!("CREATE UNIQUE INDEX b{t}_k ON b{t} (k) USING HASH"),
    ]
};
const ROW: fn(u64, u64) -> String = |_, k| format!("({k}, 'some text')");
const TEXT_ROW: fn(u64, u64) -> String = |_, k| format!("('key{k}', 'some text')");
const DOCUMENT: fn(u64, u64) -> String = |_, k| format!(r#"({{"k":{k},"v":"some text"}})"#);

const KINDS: &[Kind] = &[
    Kind {
        name: "table INSERT",
        setup: TABLE,
        fill: None,
        statement: |t, k| format!("INSERT INTO b{t} (id, val) VALUES ({k}, 'some text')"),
    },
    Kind {
        name: "table UPDATE, integer key",
        setup: TABLE,
        fill: Some(ROW),
        statement: |t, k| format!("UPDATE b{t} SET val = 'new {k}' WHERE id = {k}"),
    },
    Kind {
        name: "table UPDATE, text key",
        setup: TEXT_TABLE,
        fill: Some(TEXT_ROW),
        statement: |t, k| format!("UPDATE b{t} SET val = 'new {k}' WHERE id = 'key{k}'"),
    },
    Kind {
        name: "table UPDATE, two rows",
        setup: TABLE,
        fill: Some(ROW),
        statement: |t, k| {
            format!(
                "UPDATE b{t} SET val = 'new {k}' WHERE id IN ({k}, {})",
                k / SPACE * SPACE
            )
        },
    },
    Kind {
        name: "table DELETE",
        setup: TABLE,
        fill: Some(ROW),
        statement: |t, k| format!("DELETE FROM b{t} WHERE id = {k}"),
    },
    Kind {
        name: "table ON CONFLICT UPDATE",
        setup: TABLE,
        fill: Some(ROW),
        statement: |t, k| {
            format!("INSERT INTO b{t} (id, val) VALUES ({k}, 'x') ON CONFLICT (id) DO UPDATE SET val = 'new'")
        },
    },
    Kind {
        name: "document INSERT",
        setup: DOCUMENTS,
        fill: None,
        statement: |t, k| {
            format!(r#"INSERT INTO b{t} DOCUMENT VALUES ({{"k":{k},"v":"some text"}})"#)
        },
    },
    Kind {
        name: "document UPDATE",
        setup: DOCUMENTS,
        fill: Some(DOCUMENT),
        statement: |t, k| format!("UPDATE b{t} SET v = 'new {k}' WHERE k = {k}"),
    },
    Kind {
        name: "document DELETE",
        setup: DOCUMENTS,
        fill: Some(DOCUMENT),
        statement: |t, k| format!("DELETE FROM b{t} WHERE k = {k}"),
    },
    Kind {
        name: "KV PUT",
        setup: |t| vec![format!("CREATE KV b{t}")],
        fill: None,
        statement: |t, k| format!("KV PUT b{t}.k{k} = 'some text'"),
    },
    Kind {
        name: "KV PUT, same key",
        setup: |t| vec![format!("CREATE KV b{t}")],
        fill: None,
        statement: |t, k| format!("KV PUT b{t}.k{} = 'text {k}'", k / SPACE),
    },
    Kind {
        name: "KV DELETE",
        setup: |t| vec![format!("CREATE KV b{t}")],
        fill: None,
        statement: |t, k| {
            if k % 2 == 0 {
                format!("KV PUT b{t}.k{k} = 'some text'")
            } else {
                format!("KV DELETE b{t}.k{}", k - 1)
            }
        },
    },
    Kind {
        name: "QUEUE PUSH",
        setup: |t| vec![format!("CREATE QUEUE b{t}")],
        fill: None,
        statement: |t, k| format!("QUEUE PUSH b{t} 'message {k}'"),
    },
    Kind {
        name: "graph node INSERT",
        setup: |t| vec![format!("CREATE GRAPH b{t}")],
        fill: None,
        statement: |t, k| format!("INSERT INTO b{t} NODE (label, name) VALUES ('n{k}', 'a name')"),
    },
    Kind {
        name: "vector INSERT",
        setup: |t| vec![format!("CREATE VECTOR b{t} DIM 4 METRIC cosine")],
        fill: None,
        statement: |t, k| {
            format!(
                "INSERT INTO b{t} VECTOR (dense, content) VALUES ([1, 2, 3, {}], 'c{k}')",
                k % 97
            )
        },
    },
    Kind {
        name: "in BEGIN, one INSERT",
        setup: TABLE,
        fill: None,
        statement: |t, k| {
            format!("BEGIN;INSERT INTO b{t} (id, val) VALUES ({k}, 'some text');COMMIT")
        },
    },
    Kind {
        name: "in BEGIN, one DELETE",
        setup: TABLE,
        fill: Some(ROW),
        statement: |t, k| format!("BEGIN;DELETE FROM b{t} WHERE id = {k};COMMIT"),
    },
];

fn open() -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(directory.path().join("lock.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let runtime = RedDBRuntime::with_options(options).expect("open");
    (directory, runtime)
}

/// `clients` of `kind` over `tables` tables, and `others` that insert into
/// table `a`. Prints statements per second, p50 and p99 of each group.
fn measure(kind: &Kind, clients: u64, tables: u64, others: u64) {
    let (_directory, runtime) = open();
    let run = |sql: &str| {
        for sql in sql.split(';') {
            if let Err(error) = runtime.execute_query(sql) {
                let short: String = sql.chars().take(120).collect();
                panic!("{short}: {error}");
            }
        }
    };
    run("CREATE TABLE a (id BIGINT PRIMARY KEY, val TEXT)");
    let rows = 16_000_u64;
    for table in 0..tables {
        (kind.setup)(table).iter().for_each(|sql| run(sql));
    }
    if let Some(row) = kind.fill {
        for client in 0..clients {
            let table = client % tables;
            let form = if (kind.setup)(0)[0].contains("DOCUMENT") {
                "DOCUMENT"
            } else {
                "(id, val)"
            };
            for first in (0..rows).step_by(1_000) {
                let values: Vec<String> = (first..first + 1_000)
                    .map(|k| row(table, client * SPACE + k))
                    .collect();
                run(&format!(
                    "INSERT INTO b{table} {form} VALUES {}",
                    values.join(", ")
                ));
            }
        }
    }
    let stop = AtomicBool::new(false);
    let syncs = runtime.db().store().wal_fsync_count();
    let start = Instant::now();
    let (mut mine, mut theirs) = (Vec::new(), Vec::new());
    std::thread::scope(|scope| {
        let work = |id: u64, sql: Box<dyn Fn(u64) -> String + Send>, last: u64| {
            let (run, stop) = (&run, &stop);
            scope.spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(1_000 + id);
                let mut times = Vec::new();
                for k in 0..last {
                    if stop.load(Relaxed) {
                        break;
                    }
                    let sql = sql(k);
                    let start = Instant::now();
                    run(&sql);
                    times.push(start.elapsed().as_secs_f64() * 1e6);
                }
                times
            })
        };
        let statement = kind.statement;
        let mut running = Vec::new();
        for client in 0..clients {
            let table = client % tables;
            let last = if kind.fill.is_some() { rows } else { SPACE };
            running.push((
                true,
                work(
                    client,
                    Box::new(move |k| statement(table, client * SPACE + k)),
                    last,
                ),
            ));
        }
        for other in 0..others {
            running.push((
                false,
                work(
                    100 + other,
                    Box::new(move |k| {
                        format!(
                            "INSERT INTO a (id, val) VALUES ({}, 'some text')",
                            other * SPACE + k
                        )
                    }),
                    SPACE,
                ),
            ));
        }
        std::thread::sleep(TIME);
        stop.store(true, Relaxed);
        for (own, thread) in running {
            let times = thread.join().expect("client");
            if own {
                mine.extend(times)
            } else {
                theirs.extend(times)
            }
        }
    });
    let seconds = start.elapsed().as_secs_f64();
    let syncs = runtime.db().store().wal_fsync_count() - syncs;
    let all = mine.len() + theirs.len();
    let mut show = |times: &mut Vec<f64>| {
        times.sort_by(f64::total_cmp);
        let at = |part: f64| {
            times
                .get((times.len() as f64 * part) as usize)
                .copied()
                .unwrap_or(0.0)
        };
        format!(
            "{:.0} | {:.0} | {:.0}",
            times.len() as f64 / seconds,
            at(0.5),
            at(0.99)
        )
    };
    println!(
        "LOCK {} | {clients} | {tables} | {others} | {} | {} | {:.3}",
        kind.name,
        show(&mut mine),
        show(&mut theirs),
        syncs as f64 / all.max(1) as f64
    );
}

#[test]
#[ignore = "a measurement"]
fn store_lock() {
    let guard = |kind: &'static Kind, clients, tables, others| {
        if std::panic::catch_unwind(|| measure(kind, clients, tables, others)).is_err() {
            println!("LOCK {} | failed", kind.name);
        }
    };
    let part = std::env::var("PART").unwrap_or_default();
    for kind in KINDS {
        if part == "scale" {
            if ["table DELETE", "table INSERT", "table UPDATE, integer key"].contains(&kind.name) {
                for clients in [1, 2, 4, 8] {
                    guard(kind, clients, 1, 0);
                    guard(kind, clients, 8, 0);
                }
            }
        } else {
            guard(kind, 1, 1, 0);
            guard(kind, 8, 1, 0);
            guard(kind, 2, 1, 4);
        }
    }
    // Nobody beside the four.
    guard(&KINDS[0], 0, 1, 4);
}
