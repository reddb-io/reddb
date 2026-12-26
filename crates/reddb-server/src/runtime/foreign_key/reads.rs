//! How many rows the checks of a foreign key read. A statement must pay for
//! the rows that it changes and not for the rows that the tables hold.

use super::ROWS_READ;
use crate::api::RedDBOptions;
use crate::runtime::mvcc::set_current_connection_id;
use crate::runtime::RedDBRuntime;

/// `rows` parents with one child each, and `rows / 10` parents without one.
fn fill(runtime: &RedDBRuntime, rows: usize, parent_key: &str, child_index: bool) {
    let run = |sql: &str| {
        runtime.execute_query(sql).unwrap_or_else(|error| {
            panic!("{}: {error}", sql.chars().take(80).collect::<String>())
        });
    };
    run(&format!(
        "CREATE TABLE parents (id INT {parent_key}, name TEXT)"
    ));
    run("CREATE TABLE children (num INT PRIMARY KEY, parent INT, note TEXT, FOREIGN KEY (parent) REFERENCES parents (id))");
    if child_index {
        run("CREATE INDEX children_parent ON children (parent) USING HASH");
    }
    let insert = |table: &str, count: usize, row: &dyn Fn(usize) -> String| {
        let numbers: Vec<usize> = (1..=count).collect();
        for part in numbers.chunks(10_000) {
            let values: Vec<_> = part.iter().map(|number| row(*number)).collect();
            run(&format!("INSERT INTO {table} VALUES {}", values.join(", ")));
        }
    };
    insert("parents (id, name)", rows + rows / 10, &|n| {
        format!("({n}, 'p{n}')")
    });
    insert("children (num, parent, note)", rows, &|n| {
        format!("({n}, {n}, 'c{n}')")
    });
}

/// Rows read by the checks of `sql`, and how long it took.
fn reads(runtime: &RedDBRuntime, sql: &str) -> u64 {
    ROWS_READ.with(|count| count.set(0));
    let started = std::time::Instant::now();
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let rows = ROWS_READ.with(|count| count.get());
    println!("READS {rows:>8} {:>10.3?}  {sql}", started.elapsed());
    rows
}

fn measure(rows: usize, saved: bool, parent_key: &str, child_index: bool) -> Vec<String> {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("keys.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    fill(&runtime, rows, parent_key, child_index);
    if saved {
        runtime.checkpoint().expect("checkpoint");
    }
    println!(
        "READS -- {rows} rows, saved: {saved}, {parent_key}, index on the child: {child_index}"
    );
    let free = rows + 1;
    // Without an index on the child, a parent that goes away costs one pass.
    let pass = if child_index { 0 } else { rows as u64 + 2 };
    let statements = [
        (
            format!("INSERT INTO children (num, parent, note) VALUES ({free}, 7, 'new')"),
            2,
        ),
        ("UPDATE children SET note = 'other' WHERE num = 5".into(), 2),
        ("UPDATE parents SET name = 'other' WHERE id = 5".into(), 2),
        ("UPDATE children SET parent = 8 WHERE num = 5".into(), 2),
        (
            format!("DELETE FROM parents WHERE id = {}", free + 1),
            pass + 2,
        ),
        ("DELETE FROM children WHERE num = 9".into(), 2),
        ("BEGIN".into(), 0),
        (
            format!(
                "INSERT INTO children (num, parent, note) VALUES ({}, 7, 'new')",
                free + 1
            ),
            2,
        ),
        ("COMMIT".into(), 4),
        // Up to an eighth of the parents through the index, more with a pass.
        (
            format!(
                "UPDATE children SET parent = num + 1 WHERE num > 10 AND num <= {}",
                10 + rows / 10
            ),
            2 * (rows as u64 / 10) + 2,
        ),
        (
            format!(
                "UPDATE children SET parent = num + 2 WHERE num > 10 AND num <= {}",
                10 + rows / 5
            ),
            (rows / 5 + rows + rows / 10) as u64 + 2,
        ),
    ];
    let mut too_many = Vec::new();
    for (sql, limit) in statements {
        let count = reads(&runtime, &sql);
        if count > limit {
            too_many.push(format!(
                "{rows} rows, saved: {saved}, {parent_key}, index: {child_index}: {count} reads, limit {limit}: {sql}"
            ));
        }
    }
    too_many
}

#[test]
fn a_statement_reads_the_rows_of_its_own_keys() {
    let mut too_many = Vec::new();
    for rows in [1_000, 20_000] {
        for saved in [false, true] {
            for child_index in [true, false] {
                too_many.extend(measure(rows, saved, "PRIMARY KEY", child_index));
                if child_index {
                    too_many.extend(measure(rows, saved, "UNIQUE", child_index));
                }
            }
        }
    }
    assert!(too_many.is_empty(), "{}", too_many.join("\n"));
}

/// An older version gave the key of a `UNIQUE` no index.
#[test]
fn a_key_of_an_older_table_gets_its_index_beside_the_statements() {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("older.rdb"));
    let has_index = |runtime: &RedDBRuntime| {
        let indexes = runtime.index_store_ref().list_indices("parents");
        indexes.iter().any(|index| index.columns == ["id"])
    };
    let run = |runtime: &RedDBRuntime, sql: &str| {
        let result = runtime.execute_query(sql);
        result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    let child = |num: i64, parent: i64| {
        format!("INSERT INTO children (num, parent, note) VALUES ({num}, {parent}, 'new')")
    };
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        fill(&runtime, 5_000, "UNIQUE", true);
        run(&runtime, "DROP INDEX __key_idx_parents_id ON parents");
        assert!(!has_index(&runtime));
        // The pass ends at the parent that it looks for.
        assert!(reads(&runtime, &child(90_001, 4_000)) > 1_000);

        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let mut num = 90_002;
        while !has_index(&runtime) {
            assert!(std::time::Instant::now() < until, "no index in 60 seconds");
            run(&runtime, &child(num, 7));
            let parent = format!("INSERT INTO parents (id, name) VALUES ({num}, 'beside')");
            run(&runtime, &parent);
            num += 1;
        }
        let count = reads(&runtime, &child(num, 7));
        assert!(count <= 2, "{count} reads");
        // Rows that came during the build are in the index too.
        for parent in 90_002..num {
            run(&runtime, &child(100_000 + parent, parent));
        }
    }
    // The thread of the build can hold the file for a moment longer.
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let runtime = loop {
        match RedDBRuntime::with_options(options.clone()) {
            Ok(runtime) => break runtime,
            Err(error) => assert!(std::time::Instant::now() < until, "open again: {error}"),
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    assert!(has_index(&runtime));
    let count = reads(&runtime, &child(80_001, 7));
    assert!(count <= 2, "{count} reads");
    let error = runtime
        .execute_query(&child(80_002, 70_000))
        .expect_err("no parent");
    assert!(
        error.to_string().contains("foreign key violation"),
        "{error}"
    );
}

/// Other connections have written both tables and have not committed.
#[test]
fn open_transactions_of_others_cost_no_pass() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    fill(&runtime, 5_000, "PRIMARY KEY", true);
    for (connection, change) in [
        (
            114_610,
            "INSERT INTO children (num, parent, note) VALUES (90001, 11, 'open')",
        ),
        (114_611, "UPDATE parents SET name = 'open' WHERE id = 12"),
        (
            114_612,
            "INSERT INTO parents (id, name) VALUES (90002, 'open')",
        ),
    ] {
        set_current_connection_id(connection);
        reads(&runtime, "BEGIN");
        reads(&runtime, change);
    }
    set_current_connection_id(114_613);
    let mut too_many = Vec::new();
    for sql in [
        "INSERT INTO children (num, parent, note) VALUES (90003, 7, 'new')",
        "UPDATE children SET parent = 8 WHERE num = 5",
        "DELETE FROM parents WHERE id = 5400",
        "BEGIN",
        "INSERT INTO children (num, parent, note) VALUES (90004, 7, 'new')",
        "COMMIT",
    ] {
        let count = reads(&runtime, sql);
        if count > 10 {
            too_many.push(format!("{count} reads: {sql}"));
        }
    }
    assert!(too_many.is_empty(), "{}", too_many.join("\n"));
}
