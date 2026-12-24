//! Writes into collections with an H3 index. Not for main.
use std::time::Instant;

use super::*;

/// Processor time of this process in microseconds.
fn cpu() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").expect("stat");
    let after = stat.rsplit(')').next().expect("fields");
    let field = |n: usize| {
        after
            .split_whitespace()
            .nth(n)
            .and_then(|v| v.parse::<f64>().ok())
            .expect("ticks")
    };
    (field(11) + field(12)) * 10_000.0
}

fn place(n: u64) -> (f64, f64) {
    let mix = n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20;
    (
        48.7 + (mix % 100_000) as f64 * 3e-6,
        2.2 + (mix / 100_000 % 100_000) as f64 * 3e-6,
    )
}

fn document(n: u64) -> String {
    let (lat, lon) = place(n);
    format!(r#"({{"n":{n},"loc":{{"lat":{lat:.6},"lon":{lon:.6}}},"name":"a name"}})"#)
}

fn row(n: u64) -> String {
    let (lat, lon) = place(n);
    format!("({n}, 'a name', '{lat:.6},{lon:.6}')")
}

const ROWS: u64 = 5_000;

fn measure(name: &str, disk: bool, table: bool, statements: u64, sql: impl Fn(u64) -> String) {
    let directory = tempfile::tempdir().expect("tempdir");
    let options = if disk {
        RedDBOptions::persistent(directory.path().join("writes.rdb"))
    } else {
        RedDBOptions::in_memory()
    };
    let runtime = RedDBRuntime::with_options(options).expect("open");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    if table {
        run("CREATE TABLE t (n BIGINT PRIMARY KEY, name TEXT, loc GEOPOINT)");
        run("CREATE INDEX t_loc ON t (loc) USING H3 (7)");
    } else {
        run("CREATE DOCUMENT d");
        run("CREATE UNIQUE INDEX d_n ON d (n) USING HASH");
        run("CREATE INDEX d_loc ON d (loc) USING H3 (7)");
    }
    for first in (0..ROWS).step_by(500) {
        let values =
            |one: fn(u64) -> String| (first..first + 500).map(one).collect::<Vec<_>>().join(", ");
        if table {
            run(&format!(
                "INSERT INTO t (n, name, loc) VALUES {}",
                values(row)
            ));
        } else {
            run(&format!(
                "INSERT INTO d DOCUMENT VALUES {}",
                values(document)
            ));
        }
    }
    let texts: Vec<String> = (0..statements).map(sql).collect();
    let (before, start) = (cpu(), Instant::now());
    for text in &texts {
        run(text);
    }
    let wall = start.elapsed().as_secs_f64() * 1e6;
    println!(
        "WRITE {name}, {} | {:.2} | {:.2}",
        if disk { "disk" } else { "memory" },
        wall / statements as f64,
        (cpu() - before) / statements as f64
    );
}

#[test]
#[ignore = "a measurement"]
fn geo_writes() {
    for disk in [false, true] {
        let few = if disk { 1_500 } else { 6_000 };
        measure("document INSERT 1", disk, false, few, |i| {
            format!("INSERT INTO d DOCUMENT VALUES {}", document(ROWS + i))
        });
        measure("document INSERT 100", disk, false, few / 20, |i| {
            let first = ROWS + i * 100;
            let values: Vec<String> = (first..first + 100).map(document).collect();
            format!("INSERT INTO d DOCUMENT VALUES {}", values.join(", "))
        });
        measure("document UPDATE loc", disk, false, few, |i| {
            let (lat, lon) = place(i + 77_777);
            format!(
                "UPDATE d SET loc = {{lat: {lat:.6}, lon: {lon:.6}}} WHERE n = {}",
                i * 7 % ROWS
            )
        });
        measure("document UPDATE name", disk, false, few, |i| {
            format!("UPDATE d SET name = 'name {i}' WHERE n = {}", i * 7 % ROWS)
        });
        measure("row INSERT 1", disk, true, few, |i| {
            format!("INSERT INTO t (n, name, loc) VALUES {}", row(ROWS + i))
        });
        measure("row INSERT 100", disk, true, few / 20, |i| {
            let first = ROWS + i * 100;
            let values: Vec<String> = (first..first + 100).map(row).collect();
            format!("INSERT INTO t (n, name, loc) VALUES {}", values.join(", "))
        });
        measure("row UPDATE loc", disk, true, few, |i| {
            let (lat, lon) = place(i + 77_777);
            format!(
                "UPDATE t SET loc = '{lat:.6},{lon:.6}' WHERE n = {}",
                i * 7 % ROWS
            )
        });
        measure("row UPDATE name", disk, true, few, |i| {
            format!("UPDATE t SET name = 'name {i}' WHERE n = {}", i * 7 % ROWS)
        });
    }
}
