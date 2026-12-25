//! Every statement stops the definitions of all tables it touches, also of
//! those it doesn't name.

use crate::runtime::lock_manager::ENTERED;
use crate::runtime::RedDBRuntime;

const TABLES: &[&str] = &[
    "CREATE TABLE plain (id INT, v INT, note TEXT)",
    "CREATE TABLE other (id INT, v INT)",
    "INSERT INTO plain (id, v, note) VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
    "INSERT INTO other (id, v) VALUES (1, 1), (2, 2)",
    // A policy that asks another table.
    "CREATE TABLE guarded (id INT)",
    "INSERT INTO guarded (id) VALUES (1), (5)",
    "CREATE POLICY own ON guarded FOR SELECT USING (id IN (SELECT id FROM other))",
    "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
    "CREATE TABLE card (id INT, pin TEXT MASKED WITH DEFAULT)",
    "CREATE TABLE parent (id INT PRIMARY KEY)",
    "CREATE TABLE child (id INT, up INT REFERENCES parent(id) ON DELETE CASCADE)",
    "INSERT INTO parent (id) VALUES (1), (2)",
    "CREATE TABLE source (id INT) WITH EVENTS TO made",
    "CREATE TABLE numbered (id INT, n INT DEFAULT 7, \
     twice INT GENERATED ALWAYS AS (n * 2) STORED)",
    "CREATE VIEW seen AS SELECT id, v FROM other",
    "CREATE MATERIALIZED VIEW kept AS SELECT id FROM other",
];

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("open");
    for statement in TABLES {
        runtime.execute_query(statement).expect(statement);
    }
    runtime
}

/// Run `sql`. The tables of `touched` that no definition would wait for, and
/// whether the statement ran.
fn missed<'a>(runtime: &RedDBRuntime, sql: &str, touched: &[&'a str]) -> (Vec<&'a str>, bool) {
    ENTERED.set(Some(Vec::new()));
    let result = runtime.execute_query(sql);
    if let Err(error) = &result {
        println!("{sql}: {error}");
    }
    let entered = ENTERED.take().expect("set above");
    let missed = touched
        .iter()
        .copied()
        .filter(|table| {
            !entered
                .iter()
                .any(|fences| fences.stop_definitions_of(table))
        })
        .collect();
    (missed, result.is_ok())
}

#[test]
fn a_plain_read_stops_only_definitions_of_its_own_tables() {
    let runtime = runtime();
    for (sql, touched) in [
        ("SELECT id, v FROM plain WHERE v > 5", &["plain"][..]),
        (
            "SELECT COUNT(*) AS n FROM plain WHERE note LIKE '%a%'",
            &["plain"],
        ),
        (
            "SELECT note, SUM(v) AS total, COUNT(*) FROM plain WHERE v + 1 > 2 \
             GROUP BY note HAVING SUM(v) > 1 ORDER BY note LIMIT 5",
            &["plain"],
        ),
        (
            "SELECT DISTINCT UPPER(note) AS big, CASE WHEN v > 15 THEN 'x' ELSE 'y' END AS size \
             FROM plain WHERE v BETWEEN 1 AND 100 AND note IS NOT NULL",
            &["plain"],
        ),
        (
            "SELECT id FROM plain WHERE v > 0 AND NOW() IS NOT NULL",
            &["plain"],
        ),
        (
            "SELECT plain.id, other.v FROM plain JOIN other ON plain.id = other.id \
             WHERE plain.v > 1",
            &["plain", "other"],
        ),
        // A view is replaced by what it selects from.
        ("SELECT id FROM seen WHERE v > 0", &["other"]),
        ("SELECT id FROM kept WHERE id > 0", &["kept"]),
    ] {
        let (missed, ran) = missed(&runtime, sql, &[touched, &["card"]].concat());
        assert!(ran, "{sql}");
        // Everything it touches, and nothing more.
        assert_eq!(missed, ["card"], "{sql}");
    }
}

#[test]
fn a_statement_stops_definitions_of_tables_it_does_not_name() {
    let runtime = runtime();
    let mut refused = Vec::new();
    for (sql, touched) in [
        // Policies and masks.
        ("SELECT id FROM guarded", &["guarded", "other"][..]),
        ("SELECT id, pin FROM card", &["card"]),
        (
            "SELECT plain.id FROM plain JOIN guarded ON plain.id = guarded.id",
            &["plain", "guarded", "other"],
        ),
        // Foreign keys: the check of an INSERT, and CASCADE.
        (
            "INSERT INTO child (id, up) VALUES (1, 1)",
            &["child", "parent"],
        ),
        ("DELETE FROM parent WHERE id = 1", &["parent", "child"]),
        ("INSERT INTO numbered (id) VALUES (1)", &["numbered"]),
        // Events, and a materialized view that follows its table.
        ("INSERT INTO source (id) VALUES (1)", &["source", "made"]),
        (
            "INSERT INTO other (id, v) VALUES (3, 3)",
            &["other", "kept"],
        ),
        // Subqueries, wherever they stand.
        (
            "UPDATE plain SET v = (SELECT MAX(v) FROM other) WHERE id = 2 RETURNING id",
            &["plain", "other"],
        ),
        (
            "INSERT INTO plain (id, v) VALUES (9, 9) RETURNING (SELECT MAX(v) FROM other)",
            &["plain", "other"],
        ),
        (
            "INSERT INTO plain (id, v) SELECT id, v FROM other",
            &["plain", "other"],
        ),
        (
            "SELECT id FROM plain WHERE id IN (SELECT id FROM other)",
            &["plain", "other"],
        ),
        (
            "SELECT id FROM plain WHERE EXISTS \
             (SELECT 1 FROM other WHERE other.id = plain.id)",
            &["plain", "other"],
        ),
        (
            "SELECT id, (SELECT MAX(v) FROM other) AS most FROM plain",
            &["plain", "other"],
        ),
        (
            "SELECT id FROM plain ORDER BY (SELECT MAX(v) FROM other), id",
            &["plain", "other"],
        ),
        (
            "SELECT s.id FROM (SELECT id FROM other) AS s WHERE s.id > 0",
            &["other"],
        ),
        (
            "SELECT id FROM plain UNION SELECT id FROM other",
            &["plain", "other"],
        ),
        (
            "WITH w AS (SELECT id FROM other) \
             SELECT plain.id FROM plain JOIN w ON w.id = plain.id",
            &["plain", "other"],
        ),
        (
            "SELECT p.id FROM plain p CROSS JOIN LATERAL \
             (SELECT o.v FROM other o WHERE o.id = p.id) AS l",
            &["plain", "other"],
        ),
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY v) AS place FROM plain",
            &["plain"],
        ),
        // Everything that asks all collections.
        ("SEARCH CONTEXT 'a'", &["plain", "other"]),
        ("SELECT * FROM any LIMIT 1", &["plain", "other"]),
        (
            "SELECT LIST_HYPERTABLES() AS l FROM plain",
            &["plain", "other"],
        ),
    ] {
        let (missed, ran) = missed(&runtime, sql, touched);
        if ran {
            assert!(missed.is_empty(), "{sql}: {missed:?}");
        } else {
            refused.push(sql);
        }
    }
    // A statement that is refused shows nothing. Only few may be.
    assert!(refused.len() <= 3, "{refused:#?}");
}

#[test]
fn no_function_that_takes_the_name_of_a_table_counts_as_plain() {
    for name in crate::runtime::function_access::names_of_checked() {
        assert!(!super::touches_no_table(name), "{name}");
    }
    for name in ["KV", "CONFIG", "__KV_REF", "EMBED", "ML_CLASSIFY", "my_own"] {
        assert!(!super::touches_no_table(name), "{name}");
    }
    for name in ["count", "Upper", "NOW", "CASE", "CAST", "DATE_TRUNC"] {
        assert!(super::touches_no_table(name), "{name}");
    }
}

#[test]
fn the_names_of_the_system_are_seen() {
    for name in [
        "red.collections",
        "RED.users",
        "red_stats",
        "__red_schema_users",
    ] {
        assert!(super::may_be_a_list_of_the_system(name), "{name}");
    }
    for name in ["redis", "red", "orders", "reduced_prices"] {
        assert!(!super::may_be_a_list_of_the_system(name), "{name}");
    }
}

/// Turns a rule of a table on and off while others read it all the time. A
/// read that starts after the statement has answered sees the rule.
fn rule_beside_reads(
    before: &[&str],
    turn_on: &str,
    turn_off: &str,
    restricted: fn(&[(i64, String)]) -> bool,
) {
    use reddb_types::Value;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    let runtime = RedDBRuntime::in_memory().expect("open");
    for sql in [
        "CREATE TABLE notes (id INT, org TEXT, email TEXT)",
        "INSERT INTO notes (id, org, email) VALUES (1, 'acme', 'one@example.com'), \
         (2, 'globex', 'two@example.com')",
    ]
    .iter()
    .chain(before)
    {
        runtime.execute_query(sql).expect(sql);
    }
    let read = |n: usize| -> Vec<(i64, String)> {
        // Another text each time, so that no kept answer is used.
        let sql = format!("SELECT id, email FROM notes WHERE id < {n} ORDER BY id");
        let answer = runtime.execute_query(&sql).expect(&sql);
        let rows = answer.result.records.iter().map(|row| {
            let id = match row.get("id") {
                Some(Value::Integer(id) | Value::BigInt(id)) => *id,
                other => panic!("{other:?}"),
            };
            let email = match row.get("email") {
                Some(Value::Text(email)) => email.to_string(),
                other => format!("{other:?}"),
            };
            (id, email)
        });
        rows.collect()
    };
    // 1 of 4: the rule is on. 3 of 4: it is off. Even: it changes.
    let (turns, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
    let (with_rule, without_rule) = (AtomicUsize::new(0), AtomicUsize::new(0));
    std::thread::scope(|scope| {
        for client in 0..4_usize {
            let (read, turns, stop) = (&read, &turns, &stop);
            let (with_rule, without_rule) = (&with_rule, &without_rule);
            scope.spawn(move || {
                crate::runtime::mvcc::set_current_auth_identity(
                    "clerk".into(),
                    crate::auth::Role::Read,
                );
                crate::runtime::mvcc::set_current_tenant("acme".into());
                let mut n = 100 + client;
                while !stop.load(SeqCst) {
                    n += 4;
                    let turn = turns.load(SeqCst);
                    let rows = read(n);
                    if turns.load(SeqCst) != turn {
                        continue;
                    }
                    if turn % 4 == 1 {
                        with_rule.fetch_add(1, SeqCst);
                        assert!(restricted(&rows), "{rows:?}");
                    } else if turn % 4 == 3 {
                        without_rule.fetch_add(1, SeqCst);
                        assert_eq!(rows.len(), 2, "{rows:?}");
                        assert!(!restricted(&rows), "{rows:?}");
                    }
                }
            });
        }
        let change = || {
            for _ in 0..60 {
                for sql in [turn_on, turn_off] {
                    runtime.execute_query(sql).expect(sql);
                    turns.fetch_add(1, SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    turns.fetch_add(1, SeqCst);
                }
            }
        };
        let changed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(change));
        stop.store(true, SeqCst);
        changed.expect("changes");
    });
    println!("{turn_on}: {with_rule:?} reads with the rule, {without_rule:?} without");
    assert!(with_rule.into_inner() > 20 && without_rule.into_inner() > 20);
}

#[test]
fn a_plain_read_sees_a_row_policy_that_was_just_turned_on() {
    rule_beside_reads(
        &["CREATE POLICY own ON notes FOR SELECT USING (id = 1)"],
        "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE notes DISABLE ROW LEVEL SECURITY",
        |rows| matches!(rows, [(1, _)]),
    );
}

#[test]
fn a_plain_read_sees_tenancy_that_was_just_turned_on() {
    rule_beside_reads(
        &[],
        "ALTER TABLE notes ENABLE TENANCY ON (org)",
        "ALTER TABLE notes DISABLE TENANCY",
        |rows| matches!(rows, [(1, _)]),
    );
}

#[test]
fn a_plain_read_sees_a_mask_that_was_just_set() {
    rule_beside_reads(
        &[],
        "ALTER TABLE notes ALTER COLUMN email SET MASKED WITH EMAIL",
        "ALTER TABLE notes ALTER COLUMN email DROP MASKED",
        |rows| rows.iter().all(|(_, email)| email.contains("***")),
    );
}

/// The rules of the table are asked with its fence held: a definition of the
/// table can't end between the question and the read.
#[test]
fn a_definition_waits_for_a_read_that_has_decided() {
    let runtime = runtime();
    let sql = "SELECT id FROM plain WHERE v > 5";
    let read = reddb_rql::modes::parse_multi(sql).expect("parse");
    let decided = runtime.try_fast_read_lock(&read).expect("a plain read");
    std::thread::scope(|scope| {
        let (ended, wait) = std::sync::mpsc::channel();
        let runtime = &runtime;
        scope.spawn(move || {
            let sql = "ALTER TABLE plain ENABLE ROW LEVEL SECURITY";
            let result = runtime.execute_query(sql).map(|_| ());
            ended.send(result).expect("the test waits");
        });
        let early = wait.recv_timeout(std::time::Duration::from_millis(500));
        drop(decided);
        assert!(early.is_err(), "ALTER did not wait: {early:?}");
        wait.recv().expect("ALTER").expect("ALTER");
    });
    // Now it is no plain read any more.
    assert!(runtime.try_fast_read_lock(&read).is_none());
}
