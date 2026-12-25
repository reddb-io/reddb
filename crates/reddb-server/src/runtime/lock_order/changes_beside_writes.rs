//! Changes of a collection beside writes to it. With two orders of the same
//! locks, some of these stopped the whole server for good (B-868).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use crate::application::entity::{CreateDocumentInput, DeleteEntityInput};
use crate::application::ports::RuntimeEntityPort;
use crate::catalog::CollectionModel;
use crate::runtime::impl_kv::KvAtomicOps;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROUNDS: u64 = 12;

/// Statements are separated by `;`. The writers start after `before` and don't
/// stop for `create` and `change`, which run in turn.
struct Case {
    name: &'static str,
    before: &'static str,
    create: &'static str,
    change: &'static str,
    write: fn(&RedDBRuntime, u64),
}

fn sql(runtime: &RedDBRuntime, text: &str) {
    // Between a DROP and the next CREATE every write is refused.
    for statement in text.split(';') {
        let _ = runtime.execute_query(statement);
    }
}

fn table(runtime: &RedDBRuntime, n: u64) {
    let id = n % 40;
    let statement = match n % 6 {
        0 => format!("INSERT INTO d (id, v) VALUES ({id}, 'x')"),
        1 => format!("UPDATE d SET v = 'y' WHERE id = {id}"),
        2 => format!("UPDATE d SET v = 'z' WHERE id IN ({id}, {})", id + 1),
        3 => format!(
            "INSERT INTO d (id, v) VALUES ({id}, 'x') ON CONFLICT (id) DO UPDATE SET v = 'u'"
        ),
        4 => format!("BEGIN;UPDATE d SET v = 't' WHERE id = {id};COMMIT"),
        _ => format!("DELETE FROM d WHERE id = {id}"),
    };
    sql(runtime, &statement);
}

fn few_rows(runtime: &RedDBRuntime, n: u64) {
    let id = n % 3;
    let statement = match n % 4 {
        0 => format!("DELETE FROM d WHERE id = {id}"),
        1 => format!("INSERT INTO d (id, v) VALUES ({id}, 'x')"),
        _ => format!("UPDATE d SET v = 'y{n}' WHERE id = {id}"),
    };
    sql(runtime, &statement);
}

fn document(runtime: &RedDBRuntime, n: u64) {
    let k = n % 40;
    let statement = match n % 3 {
        0 => format!(r#"INSERT INTO d DOCUMENT VALUES ({{"k":{k},"v":"x"}})"#),
        1 => format!("UPDATE d SET v = 'y' WHERE k = {k}"),
        _ => format!("DELETE FROM d WHERE k = {k}"),
    };
    sql(runtime, &statement);
}

fn key(runtime: &RedDBRuntime, n: u64) {
    let k = n % 40;
    let statement = match n % 7 {
        0 => format!("DELETE FROM d WHERE key = 'k{k}'"),
        1 => format!("UPDATE d SET value = 'u' WHERE key = 'k{k}'"),
        2 => format!("BEGIN;KV PUT d.k{k} = 't';KV PUT d.k{} = 't';COMMIT", k + 1),
        3 => format!("KV INCR d.n{k}"),
        4 => format!("KV DELETE d.k{k}"),
        // What a PATCH over HTTP does.
        5 => {
            let changed = |_: &Value| Ok::<_, ()>(Value::text("p"));
            let _ = KvAtomicOps::new(runtime).change("d", &format!("k{k}"), changed);
            return;
        }
        _ => format!("KV PUT d.k{k} = 'x'"),
    };
    sql(runtime, &statement);
}

fn node(runtime: &RedDBRuntime, n: u64) {
    let k = n % 40;
    let statement = match n % 3 {
        0 => format!("DELETE FROM d WHERE name = 'n{k}'"),
        _ => format!("INSERT INTO d NODE (label, name) VALUES ('p', 'n{k}')"),
    };
    sql(runtime, &statement);
}

fn vector(runtime: &RedDBRuntime, n: u64) {
    let k = n % 40;
    let statement = match n % 3 {
        0 => format!("DELETE FROM d WHERE content = 'n{k}'"),
        _ => format!("INSERT INTO d VECTOR (dense, content) VALUES ([0.1, 0.2, 0.3, 0.4], 'n{k}')"),
    };
    sql(runtime, &statement);
}

fn cascade(runtime: &RedDBRuntime, n: u64) {
    let id = n % 40;
    let statement = match n % 3 {
        0 => format!("INSERT INTO p (id) VALUES ({id})"),
        1 => format!("INSERT INTO d (id, up) VALUES ({n}, {id})"),
        _ => format!("DELETE FROM p WHERE id = {id}"),
    };
    sql(runtime, &statement);
}

fn table_and_vacuum(runtime: &RedDBRuntime, n: u64) {
    match n % 7 {
        0 => sql(runtime, "VACUUM d"),
        _ => table(runtime, n),
    }
}

/// HTTP and gRPC delete by number, without the lock that SQL statements take.
fn delete_by_call(runtime: &RedDBRuntime, n: u64) {
    let Some(rows) = runtime.db().store().get_collection("d") else {
        return;
    };
    let rows = rows.query_all(|_| true);
    if let Some(row) = rows.get(n as usize % rows.len().max(1)) {
        let input = DeleteEntityInput {
            collection: "d".into(),
            id: row.id,
        };
        let _ = runtime.delete_entity(input);
    }
}

fn row_by_call(runtime: &RedDBRuntime, n: u64) {
    if n % 2 == 0 {
        return delete_by_call(runtime, n);
    }
    let id = n % 400;
    sql(
        runtime,
        &format!("INSERT INTO d (id, v) VALUES ({id}, 'x')"),
    );
}

fn document_by_call(runtime: &RedDBRuntime, n: u64) {
    if n % 2 == 0 {
        return delete_by_call(runtime, n);
    }
    let _ = runtime.create_document(CreateDocumentInput {
        collection: "d".into(),
        body: crate::json::json!({"k": (n % 40) as i64}),
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    });
}

/// The rows of the view `d`, and those of the table that it reads. No `INSERT`
/// into `d`: without the view it would create a table with this name.
fn view(runtime: &RedDBRuntime, n: u64) {
    let id = n % 40;
    match n % 4 {
        0 => sql(runtime, "REFRESH MATERIALIZED VIEW d"),
        1 => delete_by_call(runtime, n),
        2 => sql(runtime, &format!("UPDATE d SET v = 'y' WHERE id = {id}")),
        _ => sql(
            runtime,
            &format!("INSERT INTO base (id, v) VALUES ({n}, 'x')"),
        ),
    }
}

/// The server answers, whatever the order in which the threads arrive.
fn run(cases: &[Case]) {
    for case in cases {
        let name = case.name;
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("d.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        let runtime = RedDBRuntime::with_options(options).expect("open");
        let execute = move |runtime: &RedDBRuntime, statements: &str| {
            for statement in statements.split(';').filter(|text| !text.is_empty()) {
                let done = runtime.execute_query(statement);
                done.unwrap_or_else(|error| panic!("{name}, {statement}: {error}"));
            }
        };
        execute(&runtime, "CREATE TABLE other (id BIGINT PRIMARY KEY)");
        execute(&runtime, case.before);
        let stop = Arc::new(AtomicBool::new(false));
        let writes = Arc::new(AtomicU64::new(0));
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let (runtime, stop, writes) = (runtime.clone(), stop.clone(), writes.clone());
                let write = case.write;
                std::thread::spawn(move || {
                    crate::runtime::mvcc::set_current_connection_id(1_000 + writer);
                    let mut n = writer * 7;
                    while !stop.load(Relaxed) {
                        write(&runtime, n);
                        writes.fetch_add(1, Relaxed);
                        n += 1;
                    }
                })
            })
            .collect();
        let (finished, rounds) = mpsc::channel();
        let (create, change) = (case.create, case.change);
        let changes = std::thread::spawn(move || {
            crate::runtime::mvcc::set_current_connection_id(2_000);
            for round in 0..ROUNDS {
                // Without the collection an INSERT creates it.
                sql(&runtime, create);
                std::thread::sleep(Duration::from_millis(30));
                sql(&runtime, change);
                execute(
                    &runtime,
                    &format!("INSERT INTO other (id) VALUES ({round})"),
                );
                finished.send(()).expect("round");
            }
        });
        for round in 0..ROUNDS {
            match rounds.recv_timeout(Duration::from_secs(60)) {
                Ok(()) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("{name}: the server stopped in round {round}")
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        changes.join().expect(name);
        stop.store(true, Relaxed);
        for writer in writers {
            writer.join().expect(name);
        }
        assert!(writes.load(Relaxed) > 0, "{name}");
    }
}

const TABLE: &str = "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)";
const INDEX: &str = "CREATE INDEX d_i ON d (v) USING BTREE;DROP INDEX d_i ON d;\
    CREATE INDEX d_i ON d (v) USING HASH;DROP TABLE d";

#[test]
fn a_table() {
    let case = |name, change| Case {
        name,
        before: "",
        create: TABLE,
        change,
        write: table,
    };
    run(&[
        case("DROP TABLE", "DROP TABLE d"),
        case("DROP COLLECTION", "DROP COLLECTION d"),
        case("TRUNCATE", "TRUNCATE TABLE d;DROP TABLE d"),
        case(
            "ALTER TABLE",
            "ALTER TABLE d ADD COLUMN w INT DEFAULT 1;ALTER TABLE d DROP COLUMN w;DROP TABLE d",
        ),
        case("CREATE INDEX", INDEX),
        Case {
            write: table_and_vacuum,
            ..case("VACUUM", INDEX)
        },
    ]);
}

/// A `DELETE` with events holds its row locks while an `UPDATE` waits for one.
#[test]
fn a_table_with_events() {
    let events = "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT) WITH EVENTS TO q";
    run(&[
        Case {
            name: "CREATE INDEX with events",
            before: events,
            create: "CREATE INDEX d_i ON d (v) USING BTREE",
            change: "DROP INDEX d_i ON d",
            write: few_rows,
        },
        Case {
            name: "VERSIONED with events",
            before: "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT) WITH EVENTS TO q;\
                ALTER TABLE d SET VERSIONED = true",
            create: "CREATE INDEX d_i ON d (v) USING BTREE",
            change: "DROP INDEX d_i ON d",
            write: few_rows,
        },
    ]);
}

#[test]
fn a_versioned_table() {
    run(&[Case {
        name: "VERSIONED",
        before: "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT);ALTER TABLE d SET VERSIONED = true",
        create: "CREATE INDEX d_i ON d (v) USING BTREE",
        change: "DROP INDEX d_i ON d",
        write: table,
    }]);
}

#[test]
fn documents() {
    run(&[
        Case {
            name: "DROP DOCUMENT",
            before: "",
            create: "CREATE DOCUMENT d",
            change: "DROP DOCUMENT d",
            write: document,
        },
        Case {
            name: "DROP COLLECTION",
            before: "",
            create: "CREATE DOCUMENT d",
            change: "DROP COLLECTION d",
            write: document,
        },
    ]);
}

#[test]
fn keys_nodes_and_vectors() {
    run(&[
        Case {
            name: "DROP KV",
            before: "",
            create: "CREATE KV d",
            change: "DROP KV d",
            write: key,
        },
        Case {
            name: "CREATE INDEX on keys",
            before: "",
            create: "CREATE KV d",
            change: "CREATE INDEX d_i ON d (value) USING HASH;DROP INDEX d_i ON d;DROP KV d",
            write: key,
        },
        Case {
            name: "DROP GRAPH",
            before: "",
            create: "CREATE GRAPH d",
            change: "DROP GRAPH d",
            write: node,
        },
        Case {
            name: "DROP VECTOR",
            before: "",
            create: "CREATE VECTOR d DIM 4",
            change: "DROP VECTOR d",
            write: vector,
        },
    ]);
}

/// Both writes create their collection. The transaction already holds the
/// store lock then, and the other one waits for it.
#[test]
fn a_transaction_creates_a_collection_beside_another_write() {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("d.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("open");
    let (start, started) = mpsc::channel();
    let other = {
        let runtime = runtime.clone();
        std::thread::spawn(move || {
            started.recv().expect("start");
            runtime
                .execute_query("KV PUT first.k = 1")
                .expect("first write");
        })
    };
    let (finished, done) = mpsc::channel();
    let transaction = std::thread::spawn(move || {
        let locks = runtime.locks_before_keys("second");
        let _held = locks.lock();
        let store = runtime.db().store();
        let _store = store.vault_publication_lock.lock();
        start.send(()).expect("start");
        std::thread::sleep(Duration::from_millis(300));
        KvAtomicOps::new(&runtime)
            .set_holding_key(
                CollectionModel::KV,
                "second",
                "k",
                Value::Integer(1),
                None,
                &[],
                false,
                Vec::new(),
            )
            .expect("write of the transaction");
        finished.send(()).expect("end");
    });
    if done.recv_timeout(Duration::from_secs(60)) == Err(mpsc::RecvTimeoutError::Timeout) {
        panic!("the server stopped");
    }
    transaction.join().expect("transaction");
    other.join().expect("other write");
}

#[test]
fn a_cascade() {
    let case = |name, change| Case {
        name,
        before: "CREATE TABLE p (id BIGINT PRIMARY KEY)",
        create: "CREATE TABLE d (id BIGINT PRIMARY KEY, up BIGINT, \
            FOREIGN KEY (up) REFERENCES p (id) ON DELETE CASCADE)",
        change,
        write: cascade,
    };
    run(&[
        case("DROP TABLE", "DROP TABLE d"),
        case(
            "CREATE INDEX",
            "CREATE INDEX d_i ON d (up) USING BTREE;DROP INDEX d_i ON d;DROP TABLE d",
        ),
    ]);
}

#[test]
fn calls_without_sql() {
    let rows = |name, change| Case {
        name,
        before: "",
        create: TABLE,
        change,
        write: row_by_call,
    };
    let documents = |name, change| Case {
        name,
        before: "",
        create: "CREATE DOCUMENT d",
        change,
        write: document_by_call,
    };
    run(&[
        documents("DROP DOCUMENT", "DROP DOCUMENT d"),
        documents("DROP COLLECTION", "DROP COLLECTION d"),
        rows("DROP TABLE", "DROP TABLE d"),
        rows("TRUNCATE", "TRUNCATE TABLE d;DROP TABLE d"),
        rows("CREATE INDEX", INDEX),
        rows(
            "ALTER TABLE",
            "ALTER TABLE d ENABLE TENANCY ON (v);ALTER TABLE d DISABLE TENANCY;DROP TABLE d",
        ),
    ]);
}

/// The rows of a materialized view go with it, also when a view without rows
/// takes its name.
#[test]
fn a_materialized_view() {
    let case = |name, change| Case {
        name,
        before: "CREATE TABLE base (id BIGINT PRIMARY KEY, v TEXT)",
        create: "CREATE MATERIALIZED VIEW d AS SELECT id, v FROM base",
        change,
        write: view,
    };
    run(&[
        case("DROP MATERIALIZED VIEW", "DROP MATERIALIZED VIEW d"),
        case(
            "CREATE OR REPLACE VIEW",
            "CREATE OR REPLACE VIEW d AS SELECT id FROM base;DROP VIEW d",
        ),
        case(
            "CREATE OR REPLACE MATERIALIZED VIEW",
            "CREATE OR REPLACE MATERIALIZED VIEW d AS SELECT v FROM base;DROP MATERIALIZED VIEW d",
        ),
    ]);
}

/// Two clients define the same views while others refresh and read them. The
/// server stopped when `CREATE VIEW` had the store lock and waited for the
/// views, and one of the others had the views and waited for the store lock.
#[test]
fn views_defined_twice_at_once() {
    const DEFINE: &[&str] = &[
        "CREATE OR REPLACE MATERIALIZED VIEW d AS SELECT id, v FROM base",
        "CREATE OR REPLACE VIEW e AS SELECT id FROM base",
        "CREATE OR REPLACE MATERIALIZED VIEW d AS SELECT id FROM base",
        "DROP MATERIALIZED VIEW d",
        "CREATE OR REPLACE VIEW e AS SELECT id, v FROM base",
        "DROP VIEW e",
    ];
    const REFRESH: &[&str] = &["REFRESH MATERIALIZED VIEW d"];
    const READ: &[&str] = &[
        "SELECT b.v FROM base b JOIN e ON b.id = e.id",
        "SELECT id FROM base WHERE EXISTS (SELECT 1 FROM e WHERE e.id = base.id)",
        "SELECT id FROM d",
    ];
    let directory = tempfile::tempdir().expect("directory");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("views.rdb")))
            .expect("open");
    sql(
        &runtime,
        "CREATE TABLE base (id INT, v TEXT);INSERT INTO base (id, v) VALUES (1, 'x'), (2, 'y')",
    );
    let end = std::time::Instant::now() + Duration::from_secs(8);
    let (finished, clients) = mpsc::channel();
    let threads: Vec<_> = [DEFINE, DEFINE, REFRESH, REFRESH, READ, READ]
        .into_iter()
        .enumerate()
        .map(|(client, statements)| {
            let (runtime, finished) = (runtime.clone(), finished.clone());
            std::thread::spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(3_000 + client as u64);
                let (mut done, mut longest) = (0, Duration::ZERO);
                // Each client starts at another statement.
                for statement in statements.iter().cycle().skip(client) {
                    let asked = std::time::Instant::now();
                    if asked > end {
                        break;
                    }
                    done += u64::from(runtime.execute_query(statement).is_ok());
                    longest = longest.max(asked.elapsed());
                }
                finished.send(()).expect("the end of a client");
                (done, longest)
            })
        })
        .collect();
    drop(finished);
    for _ in &threads {
        let answer = clients.recv_timeout(Duration::from_secs(60));
        assert_ne!(
            answer,
            Err(mpsc::RecvTimeoutError::Timeout),
            "the server stopped"
        );
    }
    for (client, thread) in threads.into_iter().enumerate() {
        let (done, longest) = thread.join().expect("client");
        println!("client {client}: {done} statements, longest {longest:?}");
        assert!(done > 0, "client {client}");
    }
}

/// A definition that waits for a long read holds back short reads of the same
/// table for 0.1 s in each second, and no others.
#[test]
fn a_waiting_definition_costs_short_reads_a_tenth() {
    use crate::runtime::lock_manager::LockMode;
    use crate::runtime::locking::{LockerGuard, Resource};

    let runtime = RedDBRuntime::in_memory().expect("open");
    for name in ["p", "q"] {
        let create = format!("CREATE TABLE {name} (id INT PRIMARY KEY, v INT)");
        runtime.execute_query(&create).expect("table");
    }
    let mut long_read = LockerGuard::new(runtime.inner.lock_manager.clone());
    long_read
        .acquire(Resource::Collection("p".into()), LockMode::IntentShared)
        .expect("the long read");
    std::thread::scope(|scope| {
        let runtime = &runtime;
        let define = scope.spawn(|| runtime.execute_query("ALTER TABLE p ADD COLUMN w INT"));
        while runtime.inner.lock_manager.stats().waiting == 0 && !define.is_finished() {
            std::thread::sleep(Duration::from_millis(1));
        }
        // The definition gives up after 5 s. A read by key takes no lock of its
        // table, one with a filter does.
        let mut counted = Vec::new();
        for column in ["id", "v"] {
            let waited = runtime.inner.lock_manager.stats().waited;
            let start = std::time::Instant::now();
            let end = start + Duration::from_secs(2);
            let reads = ["p", "q"].map(|name| {
                scope.spawn(move || {
                    let mut done = 0u64;
                    while std::time::Instant::now() < end {
                        let read = format!("SELECT v FROM {name} WHERE {column} = {done}");
                        runtime.execute_query(&read).expect("read");
                        done += 1;
                    }
                    done
                })
            });
            let reads = reads.map(|thread| thread.join().expect("reads"));
            let waited = runtime.inner.lock_manager.stats().waited - waited;
            counted.push((column, reads, waited, start.elapsed().as_secs()));
        }
        assert!(!define.is_finished(), "the definition did not wait");
        drop(long_read);
        define.join().expect("definition").expect("definition");
        for (column, [same, other], waited, seconds) in counted {
            println!("by {column}: {same} reads of the same table, {other} of another one in 2 s, {waited} held back");
            // Two seconds touch three of these moments, and each stops the one
            // reader once. How many reads fit in between depends on the machine.
            assert!(
                waited <= seconds + 1,
                "{column}: {waited} reads in {seconds} s"
            );
            assert!(same * 4 > other, "{column}: {same} of {other} reads");
        }
    });
}

/// `EXPLAIN ANALYZE` reads the rows of the table, so it waits for a definition as
/// the `SELECT` alone does.
#[test]
fn explain_analyze_waits_for_a_definition_of_its_table() {
    use crate::runtime::lock_manager::LockMode;
    use crate::runtime::locking::{LockerGuard, Resource};

    let runtime = RedDBRuntime::in_memory().expect("open");
    for statement in [
        "CREATE TABLE t (id INT, v INT)",
        "INSERT INTO t (id, v) VALUES (1, 1), (2, 2)",
    ] {
        runtime.execute_query(statement).expect(statement);
    }
    for read in ["", "EXPLAIN ANALYZE "] {
        let read = format!("{read}SELECT COUNT(*) FROM t WHERE v > 0");
        let mut definition = LockerGuard::new(runtime.inner.lock_manager.clone());
        definition
            .acquire(Resource::Collection("t".into()), LockMode::Exclusive)
            .expect("the definition");
        std::thread::scope(|scope| {
            let (sent, done) = mpsc::channel();
            let (runtime, sql) = (&runtime, &read);
            scope.spawn(move || sent.send(runtime.execute_query(sql).map(drop)));
            let early = done.recv_timeout(Duration::from_millis(500));
            drop(definition);
            assert!(early.is_err(), "{sql} did not wait");
            done.recv().expect("read").expect(sql);
        });
    }
}

/// A long `SELECT` on one table and definitions of others.
#[test]
fn a_long_read_does_not_stop_definitions_of_other_tables() {
    let runtime = RedDBRuntime::in_memory().expect("open");
    for statement in [
        "CREATE TABLE long (id INT, note TEXT)",
        "CREATE TABLE other (id INT)",
        "CREATE MATERIALIZED VIEW kept AS SELECT id FROM other",
    ] {
        runtime.execute_query(statement).expect(statement);
    }
    let read = |tag: usize| {
        // 64 patterns that match no row: a long read of a small table.
        let filter: Vec<String> = (0..64)
            .map(|k| format!("note LIKE '{}%b{k}'", "%a".repeat(12)))
            .collect();
        let sql = format!(
            "SELECT COUNT(*) AS n FROM long WHERE ({}) AND id <> -{tag}",
            filter.join(" OR ")
        );
        let began = std::time::Instant::now();
        runtime.execute_query(&sql).expect("read");
        began.elapsed()
    };
    // Definitions give up after 5 s, so the read has to be longer, on any machine.
    let (mut rows, mut took) = (0, Duration::ZERO);
    while took < Duration::from_secs(9) {
        let grow = if rows == 0 { 2_000 } else { rows };
        for first in (0..grow).step_by(500) {
            let values: Vec<String> = (first..first + 500)
                .map(|id| format!("({}, '{}')", rows + id, "a".repeat(400)))
                .collect();
            let insert = format!("INSERT INTO long (id, note) VALUES {}", values.join(", "));
            runtime.execute_query(&insert).expect("rows");
        }
        rows += grow;
        took = read(rows);
        println!("{rows} rows, a read of {took:?}");
        assert!(rows < 300_000, "no read is long enough");
    }
    std::thread::scope(|scope| {
        let long = scope.spawn(|| read(1));
        std::thread::sleep(Duration::from_millis(500));
        let mut refused = Vec::new();
        for statement in [
            "CREATE TABLE new (id INT)",
            "ALTER TABLE other ADD COLUMN v INT",
            "REFRESH MATERIALIZED VIEW kept",
            "DROP TABLE new",
        ] {
            let (began, beside) = (std::time::Instant::now(), !long.is_finished());
            let result = runtime.execute_query(statement).map(|_| ());
            println!(
                "{statement}: {:?}, beside the read: {beside}, {result:?}",
                began.elapsed()
            );
            if let Err(error) = result {
                refused.push(format!("{statement}: {error}"));
            }
        }
        println!("the read took {:?}", long.join().expect("long read"));
        assert!(refused.is_empty(), "{refused:#?}");
    });
}
