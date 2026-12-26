//! A statement about one row, key or message finds it by an index. It must not
//! go through the other rows in memory: after a checkpoint these are all rows
//! changed since then, and without one they are the whole table.
//!
//! This counts rows and not time, so it gives the same answer on any machine.
//! Rows that a statement reads from the pages of a checkpoint are not counted.
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashMap;

/// Rows in every collection before the others are changed.
const FIRST_ROWS: u64 = 2_000;
/// Rows changed since the checkpoint. The last number is more than the 16,384
/// that the server remembers one by one.
const CHANGED: [u64; 3] = [0, 1_000, 20_000];
/// A statement may look at so many rows of small collections beside its own.
const MOST: u64 = 100;
const TRIES: u64 = 3;

/// Statements that still go through the rows in memory. A line goes away
/// together with the repair of its statement.
const NOT_YET: [&str; 0] = [];

/// A name, and the statements for one try. `{k}` is another number in each try,
/// `{m}` a message that was read before.
const CASES: [(&str, &[&str]); 28] = [
    ("SELECT by key", &["SELECT n FROM t WHERE id = {k}"]),
    (
        "SELECT by the key of a changed row",
        &["SELECT n FROM t WHERE id = 60{k}"],
    ),
    ("SELECT without a match", &["SELECT n FROM t WHERE id = 900000{k}"]),
    ("SELECT by a HASH index", &["SELECT id FROM t WHERE code = 'c1{k}'"]),
    ("SELECT by a BTREE index", &["SELECT id FROM t WHERE n = 2{k}"]),
    (
        "SELECT by key in a transaction",
        &["BEGIN", "SELECT n FROM t WHERE id = 3{k}", "COMMIT"],
    ),
    ("INSERT", &["INSERT INTO t (id, code, n) VALUES (800000{k}, 'new{k}', 0)"]),
    (
        "INSERT ON CONFLICT",
        &["INSERT INTO t (id, code, n) VALUES (4{k}, 'x', 0) ON CONFLICT (id) DO UPDATE SET n = 1"],
    ),
    (
        "INSERT in a transaction",
        &["BEGIN", "INSERT INTO t (id, code, n) VALUES (810000{k}, 'in{k}', 0)", "COMMIT"],
    ),
    ("UPDATE by key", &["UPDATE t SET n = 1 WHERE id = 5{k}"]),
    ("UPDATE of a changed row", &["UPDATE t SET n = 1 WHERE id = 61{k}"]),
    (
        "UPDATE in a transaction",
        &["BEGIN", "UPDATE t SET n = 1 WHERE id = 6{k}", "COMMIT"],
    ),
    ("DELETE by key", &["DELETE FROM t WHERE id = 7{k}"]),
    ("DELETE of a changed row", &["DELETE FROM t WHERE id = 62{k}"]),
    (
        "DELETE in a transaction",
        &["BEGIN", "DELETE FROM t WHERE id = 8{k}", "COMMIT"],
    ),
    ("KV GET", &["KV GET cache.saved_{k}"]),
    ("KV GET without a match", &["KV GET cache.absent_{k}"]),
    ("KV in SQL", &["SELECT KV('cache', 'saved_{k}') AS v"]),
    ("KV PUT", &["KV PUT cache.saved_1{k} = 'again'"]),
    ("KV PUT of a new key", &["KV PUT cache.fresh_{k} = 'new'"]),
    (
        "KV PUT in a transaction",
        &["BEGIN", "KV PUT cache.saved_2{k} = 'again'", "COMMIT"],
    ),
    ("KV DELETE", &["KV DELETE cache.saved_3{k}"]),
    ("KV INCR", &["KV INCR cache.counted_{k}", "KV INCR cache.counted_{k}"]),
    (
        "KV INCR in a transaction",
        &["BEGIN", "KV INCR cache.counted_2{k}", "COMMIT"],
    ),
    ("QUEUE PUSH", &["QUEUE PUSH quiet 'more'"]),
    ("QUEUE POP", &["QUEUE POP quiet COUNT 1"]),
    ("QUEUE ACK", &["QUEUE ACK quiet GROUP workers '{m}'"]),
    (
        "QUEUE ACK in a transaction",
        &["BEGIN", "QUEUE ACK quiet GROUP workers '{m}'", "COMMIT"],
    ),
];

fn run(runtime: &RedDBRuntime, sql: &str) -> reddb_server::runtime::RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(200)]))
}

/// The rows in memory that were gone through so far, for each collection.
fn walked(runtime: &RedDBRuntime) -> HashMap<String, u64> {
    let store = runtime.db().store();
    store
        .list_collections()
        .into_iter()
        .filter_map(|name| {
            let rows = store.get_collection(&name)?.rows_walked_in_memory();
            Some((name, rows))
        })
        .collect()
}

fn rows_in_memory(runtime: &RedDBRuntime, collection: &str) -> u64 {
    let rows = runtime
        .db()
        .store()
        .get_collection(collection)
        .expect("collection");
    let mut count = 0;
    rows.for_each_entity(|_| {
        count += 1;
        true
    });
    count
}

/// `count` rows and keys from `first` on, 500 in one statement.
fn insert(runtime: &RedDBRuntime, first: u64, count: u64, key: &str) {
    for start in (first..first + count).step_by(500) {
        let ids = start..(start + 500).min(first + count);
        let rows: Vec<_> = ids
            .clone()
            .map(|id| format!("({id}, 'c{id}', {id})"))
            .collect();
        let keys: Vec<_> = ids.map(|id| format!("('{key}_{id}', 'v')")).collect();
        run(
            runtime,
            &format!("INSERT INTO t (id, code, n) VALUES {}", rows.join(", ")),
        );
        run(
            runtime,
            &format!(
                "INSERT INTO cache KV (key, value) VALUES {}",
                keys.join(", ")
            ),
        );
    }
}

fn open(directory: &tempfile::TempDir, primary: bool, saved: bool, changed: u64) -> RedDBRuntime {
    let mut options =
        RedDBOptions::persistent(directory.path().join("data.rdb")).with_auto_checkpoint(0);
    if primary {
        options = options.with_replication(ReplicationConfig::primary());
    }
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    for sql in [
        // The cleanup goes through rows whenever it likes.
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        "CREATE TABLE t (id INT PRIMARY KEY, code TEXT, n INT)",
        "CREATE INDEX t_code ON t (code) USING HASH",
        "CREATE INDEX t_n ON t (n) USING BTREE",
        "CREATE KV cache",
        "CREATE QUEUE quiet",
        "QUEUE GROUP CREATE quiet workers",
        "CREATE QUEUE busy",
    ] {
        run(&runtime, sql);
    }
    insert(&runtime, 0, FIRST_ROWS, "saved");
    for message in 0..20 {
        run(&runtime, &format!("QUEUE PUSH quiet 'm{message}'"));
    }
    if saved {
        runtime.checkpoint().expect("checkpoint");
    }
    if changed > 0 {
        run(
            &runtime,
            "UPDATE t SET n = n + 1 WHERE id >= 500 AND id < 1000",
        );
        insert(&runtime, 1_000_000, changed, "changed");
        for message in 0..changed / 10 {
            run(&runtime, &format!("QUEUE PUSH busy 'm{message}'"));
        }
    }
    runtime
}

fn a_message(runtime: &RedDBRuntime) -> String {
    let answer = run(runtime, "QUEUE READ quiet GROUP workers CONSUMER c COUNT 1");
    match answer
        .result
        .records
        .first()
        .and_then(|row| row.get("message_id"))
    {
        Some(Value::Text(id)) => id.to_string(),
        other => panic!("message_id: {other:?}"),
    }
}

/// The rows in memory that one try went through, and the collection with the
/// most of them. The smallest of a few tries, because other work of the server
/// is counted too.
fn looked_at(runtime: &RedDBRuntime, statements: &[&str]) -> (u64, String) {
    (1..=TRIES)
        .map(|k| {
            let message = if statements.iter().any(|sql| sql.contains("{m}")) {
                a_message(runtime)
            } else {
                String::new()
            };
            let statements: Vec<_> = statements
                .iter()
                .map(|sql| sql.replace("{k}", &k.to_string()).replace("{m}", &message))
                .collect();
            let before = walked(runtime);
            for sql in &statements {
                run(runtime, sql);
            }
            let new: Vec<_> = walked(runtime)
                .into_iter()
                .map(|(name, rows)| (rows - before.get(&name).unwrap_or(&0), name))
                .collect();
            let all = new.iter().map(|(rows, _)| rows).sum();
            let (_, most) = new.into_iter().max().expect("a collection");
            (all, most)
        })
        .min()
        .expect("a try")
}

#[test]
fn a_statement_about_one_row_does_not_go_through_the_others() {
    set_current_connection_id(1);
    let mut worst = vec![(0, String::new()); CASES.len()];
    for primary in [false, true] {
        for saved in [true, false] {
            for changed in CHANGED {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = open(&directory, primary, saved, changed);
                for (case, (name, statements)) in CASES.iter().enumerate() {
                    let (rows, most) = looked_at(&runtime, statements);
                    println!(
                        "ROWS {rows} {name}; {most}; primary {primary}, saved {saved}, {changed} new"
                    );
                    worst[case] = (rows, most).max(worst[case].clone());
                }
                // A checkpoint in between would have emptied the memory, and
                // the numbers above would say nothing.
                for collection in ["t", "cache"] {
                    let left = rows_in_memory(&runtime, collection);
                    assert!(
                        left >= changed,
                        "{collection}: {left} of {changed} rows left"
                    );
                }
            }
        }
    }

    // The count must see a walk, or every number above could be 0 by mistake.
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory, false, false, 0);
    let (walk, _) = looked_at(&runtime, &["SELECT id FROM t WHERE code LIKE '%zz{k}%'"]);
    assert!(
        walk >= FIRST_ROWS,
        "a read of the whole table counted {walk} rows"
    );

    let grown: Vec<_> = CASES
        .iter()
        .zip(worst)
        .filter(|(_, (rows, _))| *rows > MOST)
        .map(|((name, _), worst)| (*name, worst))
        .collect();
    let new: Vec<_> = grown
        .iter()
        .filter(|(name, _)| !NOT_YET.contains(name))
        .collect();
    assert!(
        new.is_empty(),
        "these look at more than {MOST} rows: {new:#?}"
    );
    let repaired: Vec<_> = NOT_YET
        .iter()
        .filter(|name| !grown.iter().any(|(grown, _)| grown == *name))
        .collect();
    assert!(
        repaired.is_empty(),
        "take these out of NOT_YET: {repaired:?}"
    );
}
