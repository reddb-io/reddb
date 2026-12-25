//! What a write may take for granted once it no longer has its table for
//! itself: the uniqueness rules, and the rows its transaction can see.
use super::index_store::MutationTestPhase;
use super::mvcc::set_current_connection_id;
use super::RedDBRuntime;
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::Duration;

const LONG: Duration = Duration::from_secs(60);

fn open(directory: &tempfile::TempDir) -> Arc<RedDBRuntime> {
    let options = crate::RedDBOptions::persistent(directory.path().join("lock.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(128 * 1024 * 1024);
    Arc::new(RedDBRuntime::with_options(options).expect("runtime"))
}

/// Runs `sql` for a client and returns how many rows it changed.
fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    let answer = runtime.execute_query(sql);
    answer
        .map(|answer| answer.affected_rows)
        .map_err(|error| error.to_string())
}

fn number(runtime: &RedDBRuntime, sql: &str) -> i64 {
    set_current_connection_id(9);
    let answer = runtime.execute_query(sql).expect(sql);
    match answer.result.records[0].get("n") {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    }
}

fn has_index(runtime: &RedDBRuntime, table: &str, name: &str) -> bool {
    let indexes = runtime.index_store_ref().list_indices(table);
    indexes.iter().any(|index| index.name == name)
}

/// B-1042. The `UPDATE` has looked at the rules of its table when somebody adds
/// one. Whatever happens then, the table must not keep the new rule and two rows
/// that break it.
#[test]
fn an_update_beside_a_new_unique_index_keeps_its_rule() {
    let mut broken = Vec::new();
    for (table, id) in [("keyed", "INTEGER PRIMARY KEY"), ("plain", "INTEGER")] {
        for change in [
            "SET code = 7 WHERE id >= 0 AND id < 10",
            "SET code = code / 2 WHERE id >= 0 AND id < 10",
            "SET code = 7 WHERE id = 3",
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let runtime = open(&directory);
            let create = format!("CREATE TABLE {table} (id {id}, code INTEGER)");
            on(&runtime, 1, &create).expect("table");
            let rows: Vec<_> = (0..50).map(|n| format!("({n}, {n})")).collect();
            let insert = format!("INSERT INTO {table} (id, code) VALUES {}", rows.join(","));
            on(&runtime, 1, &insert).expect("rows");

            let (found, has_found) = mpsc::channel();
            let (go, may_go) = mpsc::channel::<()>();
            let channels = parking_lot::Mutex::new((found, may_go));
            let first = AtomicBool::new(true);
            let hook = move |_: &str, phase| {
                if phase == MutationTestPhase::DmlTargetsSelected
                    && first.swap(false, Ordering::SeqCst)
                {
                    let channels = channels.lock();
                    let _ = channels.0.send(());
                    let _ = channels.1.recv_timeout(LONG);
                }
            };
            let store = runtime.index_store_ref();
            store.set_mutation_test_hook(Some(Arc::new(hook)));
            let (server, sql) = (Arc::clone(&runtime), format!("UPDATE {table} {change}"));
            let update = std::thread::spawn(move || on(&server, 1, &sql));
            has_found
                .recv_timeout(LONG)
                .unwrap_or_else(|_| panic!("{table}: UPDATE {change} was not stopped"));

            let (server, name) = (Arc::clone(&runtime), format!("{table}_code"));
            let sql = format!("CREATE UNIQUE INDEX {name} ON {table} (code)");
            let (done, is_done) = mpsc::channel();
            let index = std::thread::spawn(move || {
                let answer = on(&server, 2, &sql);
                let _ = done.send(());
                answer
            });
            // It is ready now, or it waits for the UPDATE.
            let waited = is_done.recv_timeout(Duration::from_secs(1)).is_err();
            go.send(()).expect("the UPDATE waits");
            let update = update.join().expect("UPDATE");
            let index = index.join().expect("CREATE UNIQUE INDEX");
            store.set_mutation_test_hook(None);

            let all = number(&runtime, &format!("SELECT COUNT(*) AS n FROM {table}"));
            assert_eq!(all, 50, "{table}: {change}");
            let codes = format!("SELECT COUNT(DISTINCT code) AS n FROM {table}");
            let codes = number(&runtime, &codes);
            let ruled = has_index(&runtime, table, &name);
            println!("{table}, {change}: {codes} of 50, rule {ruled}, waited {waited}, UPDATE {update:?}, index {index:?}");
            if ruled && codes != 50 {
                broken.push(format!("{table}: {change}: {codes} of 50 values"));
            }
            assert!(
                ruled || codes != 50,
                "{table}: {change}: no rule, no reason"
            );
        }
    }
    assert!(broken.is_empty(), "values twice under a rule: {broken:?}");
}

/// The same for two `INSERT`s of one value, which may lock only their keys.
#[test]
fn inserts_beside_a_new_unique_index_keep_its_rule() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory);
    let mut broken = Vec::new();
    let (mut ruled, mut refused) = (0, 0);
    for round in 0..400 {
        let key = if round % 2 == 0 { " PRIMARY KEY" } else { "" };
        let table = format!("round_{round}");
        let create = format!("CREATE TABLE {table} (id INTEGER{key}, code INTEGER)");
        on(&runtime, 1, &create).expect("table");
        let first = format!("INSERT INTO {table} (id, code) VALUES (1, 1)");
        on(&runtime, 1, &first).expect("row");
        let start = Arc::new(Barrier::new(3));
        let threads: Vec<_> = [
            format!("INSERT INTO {table} (id, code) VALUES (2, 7)"),
            format!("INSERT INTO {table} (id, code) VALUES (3, 7)"),
            format!("CREATE UNIQUE INDEX {table}_code ON {table} (code)"),
        ]
        .into_iter()
        .zip(1..)
        .map(|(sql, client)| {
            let (server, start) = (Arc::clone(&runtime), Arc::clone(&start));
            std::thread::spawn(move || {
                start.wait();
                // Each of them is the last one to start for a while.
                std::thread::sleep(Duration::from_micros(round * client % 300));
                on(&server, client, &sql)
            })
        })
        .collect();
        for thread in threads {
            refused += u64::from(thread.join().expect("thread").is_err());
        }
        let sevens = format!("SELECT COUNT(*) AS n FROM {table} WHERE code = 7");
        let sevens = number(&runtime, &sevens);
        if has_index(&runtime, &table, &format!("{table}_code")) {
            ruled += 1;
            if sevens != 1 {
                broken.push(format!("{table}: {sevens} rows with the value"));
            }
        } else {
            assert_eq!(sevens, 2, "{table}: no rule, no reason");
        }
    }
    println!("{ruled} of 400 with the rule, {refused} statements refused");
    assert!(broken.is_empty(), "values twice under a rule: {broken:?}");
}

/// An `INSERT` that locks only its key has found the key free. The new rule for
/// the other column comes before it stores its row.
#[test]
fn an_insert_with_only_its_key_locked_sees_a_new_unique_index() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory);
    for sql in [
        "CREATE TABLE keyed (id INTEGER PRIMARY KEY, code INTEGER)",
        "INSERT INTO keyed (id, code) VALUES (1, 7)",
    ] {
        on(&runtime, 1, sql).expect(sql);
    }
    let (ready, is_ready) = mpsc::channel();
    let server = Arc::clone(&runtime);
    super::KEY_IS_FREE.set(Some(Box::new(move || {
        let index = std::thread::spawn(move || {
            on(&server, 2, "CREATE UNIQUE INDEX keyed_code ON keyed (code)")
        });
        // It has to wait for the topology only, and nobody holds that now.
        let until = std::time::Instant::now() + LONG;
        while !index.is_finished() && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = ready.send(index.is_finished());
    })));
    let insert = "INSERT INTO keyed (id, code) VALUES ($1, $2)";
    let same_code = |id| [Value::Integer(id), Value::Integer(7)];
    let second = runtime.execute_query_with_params(insert, &same_code(2));
    let ready = is_ready.try_recv();
    assert_eq!(
        ready,
        Ok(true),
        "the INSERT did not stop, or the index waited"
    );
    assert!(has_index(&runtime, "keyed", "keyed_code"));
    let third = runtime.execute_query_with_params(insert, &same_code(3));
    let sevens = number(&runtime, "SELECT COUNT(*) AS n FROM keyed WHERE code = 7");
    println!(
        "2 of 3 INSERTs refused: {}, {}; rows {sevens}",
        second.is_err(),
        third.is_err()
    );
    assert_eq!(sevens, 1, "a value twice under a rule");
    assert!(second.is_err() && third.is_err());
    let other = [Value::Integer(4), Value::Integer(8)];
    runtime
        .execute_query_with_params(insert, &other)
        .expect("another value");
}

/// B-1043. A row that somebody else stored after `BEGIN` is not there for a
/// `SELECT` of the transaction, so its `UPDATE` and `DELETE` leave it alone.
/// Under `READ COMMITTED` each statement sees it.
#[test]
fn a_transaction_leaves_rows_alone_that_it_cannot_see() {
    let mut wrong = Vec::new();
    for (level, sees) in [
        ("BEGIN", false),
        ("BEGIN ISOLATION LEVEL REPEATABLE READ", false),
        ("BEGIN ISOLATION LEVEL READ COMMITTED", true),
    ] {
        for change in [
            "UPDATE seen SET n = n + 1 WHERE id = 100",
            "UPDATE seen SET n = n + 1 WHERE id >= 100",
            "UPDATE seen SET n = 5 WHERE id = 100",
            "UPDATE seen SET n = 5 WHERE id >= 100",
            "DELETE FROM seen WHERE id = 100",
            "DELETE FROM seen WHERE id >= 100",
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let runtime = open(&directory);
            for sql in [
                "CREATE TABLE seen (id INTEGER PRIMARY KEY, n INTEGER)",
                "INSERT INTO seen (id, n) VALUES (1, 0), (2, 0)",
            ] {
                on(&runtime, 1, sql).expect(sql);
            }
            on(&runtime, 1, level).expect(level);
            on(&runtime, 1, "UPDATE seen SET n = 3 WHERE id = 1").expect("own row");
            on(&runtime, 2, "INSERT INTO seen (id, n) VALUES (100, 0)").expect("a new row");
            set_current_connection_id(1);
            let select = "SELECT id FROM seen WHERE id = 100";
            let read = runtime.execute_query(select).expect(select);
            let read = !read.result.records.is_empty();
            let changed = on(&runtime, 1, change);
            let commit = on(&runtime, 1, "COMMIT");
            let left = number(
                &runtime,
                "SELECT COUNT(*) AS n FROM seen WHERE id = 100 AND n = 0",
            );
            let own = number(&runtime, "SELECT n FROM seen WHERE id = 1");
            println!("{level}, {change}: SELECT sees it: {read}, changed {changed:?}, COMMIT {commit:?}, left alone {left}, own row {own}");
            let right = read == sees
                && changed == Ok(u64::from(sees))
                && commit.is_ok()
                && left == i64::from(!sees)
                && own == 3;
            if !right {
                wrong.push(format!("{level}: {change}"));
            }
        }
    }
    assert!(wrong.is_empty(), "wrong for {wrong:#?}");
}
