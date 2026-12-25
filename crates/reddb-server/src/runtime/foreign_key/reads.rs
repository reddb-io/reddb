//! How many rows the checks of a foreign key read. A statement must pay for
//! the rows that it changes and not for the rows that the tables hold.

use super::ROWS_READ;
use crate::api::RedDBOptions;
use crate::runtime::RedDBRuntime;

/// `rows` parents with one child each, and `rows / 10` parents without one.
fn fill(runtime: &RedDBRuntime, rows: usize, child_index: bool) {
    let run = |sql: &str| {
        runtime.execute_query(sql).unwrap_or_else(|error| {
            panic!("{}: {error}", sql.chars().take(80).collect::<String>())
        });
    };
    run("CREATE TABLE parents (id INT PRIMARY KEY, name TEXT)");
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

fn measure(rows: usize, saved: bool, child_index: bool) -> Vec<String> {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("keys.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    fill(&runtime, rows, child_index);
    if saved {
        runtime.checkpoint().expect("checkpoint");
    }
    println!("READS -- {rows} rows, saved: {saved}, index on the child: {child_index}");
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
    ];
    let mut too_many = Vec::new();
    for (sql, limit) in statements {
        let count = reads(&runtime, &sql);
        if count > limit {
            too_many.push(format!(
                "{rows} rows, saved: {saved}, index: {child_index}: {count} reads, limit {limit}: {sql}"
            ));
        }
    }
    too_many
}

#[test]
fn a_statement_reads_the_rows_of_its_own_keys() {
    let mut too_many = Vec::new();
    for rows in [1_000, 100_000] {
        for saved in [false, true] {
            for child_index in [true, false] {
                too_many.extend(measure(rows, saved, child_index));
            }
        }
    }
    assert!(too_many.is_empty(), "{}", too_many.join("\n"));
}
