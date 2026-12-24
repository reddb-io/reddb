use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::cell::Cell;

thread_local! {
    /// Statements this thread answered from one end of an index.
    pub(super) static READS: Cell<u64> = const { Cell::new(0) };
    /// Read as before, and how many statements did.
    pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
    pub(super) static FULL_READS: Cell<u64> = const { Cell::new(0) };
}

fn open(directory: &tempfile::TempDir) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("end.rdb")))
        .expect("runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<(Option<Value>, Option<Value>)> {
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let records = answer.result.records.iter();
    records
        .map(|record| (record.get("id").cloned(), record.get("at").cloned()))
        .collect()
}

/// The answer, checked against the one of the full read, and whether it came
/// from the end of the index.
fn same(
    runtime: &RedDBRuntime,
    sql: &str,
    state: &str,
) -> (Vec<(Option<Value>, Option<Value>)>, bool) {
    let before = READS.with(Cell::get);
    let answer = rows(runtime, sql);
    let used = READS.with(Cell::get) != before;
    // Written another way, so that no stored answer is repeated.
    let full_reads = FULL_READS.with(Cell::get);
    OFF.with(|off| off.set(true));
    let expected = rows(runtime, &sql.replace("SELECT id, at", "SELECT  id,  at"));
    OFF.with(|off| off.set(false));
    assert_eq!(answer, expected, "{state}: {sql}");
    assert!(!used || FULL_READS.with(Cell::get) != full_reads, "{sql}");
    (answer, used)
}

struct Random(u64);
impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}

/// How `at` is written for a row: `None` leaves the column out.
type Writes = fn(&mut Random, u64) -> Option<String>;

fn insert(runtime: &RedDBRuntime, random: &mut Random, ids: std::ops::Range<u64>, at: Writes) {
    let mut with = Vec::new();
    let mut without = Vec::new();
    for id in ids {
        let kind = random.below(20);
        match at(random, id) {
            Some(value) => with.push(format!("({id}, {kind}, {value})")),
            None => without.push(format!("({id}, {kind})")),
        }
    }
    for (columns, values) in [("id, kind, at", with), ("id, kind", without)] {
        for part in values.chunks(500) {
            run(
                runtime,
                &format!("INSERT INTO t ({columns}) VALUES {}", part.join(", ")),
            );
        }
    }
}

const CONDITIONS: &[&str] = &[
    "",
    "WHERE kind = 3",
    "WHERE kind <> 3 AND id > 40",
    "WHERE kind = 99",
    "WHERE at IS NOT NULL",
    "WHERE at IS NULL",
];

fn compare(runtime: &RedDBRuntime, random: &mut Random, middle: &str, state: &str) -> u64 {
    let ranges = [
        format!("WHERE at < {middle}"),
        format!("WHERE at >= {middle} AND kind <> 5"),
        format!("WHERE at = {middle}"),
    ];
    let conditions = CONDITIONS
        .iter()
        .copied()
        .chain(ranges.iter().map(String::as_str));
    let mut used = 0;
    for condition in conditions {
        for order in [
            "at",
            "at DESC",
            "at NULLS FIRST",
            "at DESC NULLS LAST",
            "t.at DESC NULLS FIRST",
        ] {
            let limit = 1 + random.below(30);
            let window = match random.below(3) {
                0 => format!("LIMIT {limit} OFFSET {}", random.below(40)),
                _ => format!("LIMIT {limit}"),
            };
            let sql = format!("SELECT id, at FROM t {condition} ORDER BY {order} {window}");
            used += u64::from(same(runtime, &sql, state).1);
        }
    }
    used
}

#[test]
fn an_index_end_answers_as_the_full_read_does() {
    let cases: [(&str, &str, &str, Writes); 7] = [
        ("every row", "INTEGER", "2500", |random, _| {
            Some(random.below(5_000).to_string())
        }),
        ("not null", "INTEGER NOT NULL", "50", |random, _| {
            Some(random.below(100).to_string())
        }),
        ("nulls", "INTEGER", "2500", |random, _| {
            Some(match random.below(50) {
                0 => "NULL".into(),
                _ => random.below(5_000).to_string(),
            })
        }),
        ("left out", "INTEGER", "2500", |random, _| {
            (random.below(50) != 0).then(|| random.below(5_000).to_string())
        }),
        ("float", "FLOAT", "0.0", |random, _| {
            Some(match random.below(40) {
                0 => "-0.0".into(),
                1 => "0.0".into(),
                n => format!("{}.5", i64::try_from(n * random.below(99)).unwrap() - 1_900),
            })
        }),
        ("text", "TEXT", "'m'", |random, _| {
            let letter = char::from(b'a' + u8::try_from(random.below(26)).unwrap());
            Some(format!(
                "'{letter}{}'",
                "é".repeat(random.below(12) as usize)
            ))
        }),
        ("time", "TIMESTAMP", "1700000500", |random, _| {
            Some((1_700_000_000 + random.below(1_000)).to_string())
        }),
    ];
    for (name, column, middle, at) in cases {
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        let directory = tempfile::tempdir().expect("directory");
        let mut runtime = open(&directory);
        run(
            &runtime,
            &format!("CREATE TABLE t (id INTEGER, kind INTEGER, at {column})"),
        );
        run(&runtime, "CREATE INDEX t_at ON t (at) USING BTREE");
        insert(&runtime, &mut random, 0..2_500, at);
        let mut used = compare(&runtime, &mut random, middle, &format!("{name}, new"));
        runtime.flush().expect("checkpoint");
        used += compare(&runtime, &mut random, middle, &format!("{name}, on disk"));
        insert(&runtime, &mut random, 2_500..3_000, at);
        run(&runtime, "DELETE FROM t WHERE kind = 7");
        for id in 0..60 {
            let Some(value) = at(&mut random, id) else {
                continue;
            };
            let id = id * 41;
            run(
                &runtime,
                &format!("UPDATE t SET at = {value} WHERE id = {id}"),
            );
        }
        run(&runtime, "UPDATE t SET kind = 3 WHERE kind = 4");
        used += compare(&runtime, &mut random, middle, &format!("{name}, changed"));
        runtime.flush().expect("checkpoint");
        used += compare(
            &runtime,
            &mut random,
            middle,
            &format!("{name}, on disk again"),
        );
        drop(runtime);
        runtime = open(&directory);
        used += compare(
            &runtime,
            &mut random,
            middle,
            &format!("{name}, opened again"),
        );
        assert!(used > 20, "{name}: the index answered {used} statements");
    }
}

fn table_with_times(directory: &tempfile::TempDir, rows: u64) -> RedDBRuntime {
    let runtime = open(directory);
    run(
        &runtime,
        "CREATE TABLE t (id INTEGER, kind INTEGER, at INTEGER)",
    );
    run(&runtime, "CREATE INDEX t_at ON t (at) USING BTREE");
    // Batches with one time each.
    insert(&runtime, &mut Random(7), 0..rows, |_, id| {
        Some((id / 300).to_string())
    });
    runtime.flush().expect("checkpoint");
    runtime
}

const NEWEST: &str = "SELECT id, at FROM t ORDER BY at DESC LIMIT 10";

#[test]
fn many_equal_values_at_the_border_keep_their_order() {
    let directory = tempfile::tempdir().expect("directory");
    // The two reads across a border take all 600 rows of both values.
    let runtime = table_with_times(&directory, 24_000);
    let (newest, used) = same(&runtime, NEWEST, "equal values");
    assert!(used, "300 equal values are few of 24,000 rows");
    let ids: Vec<_> = newest.into_iter().map(|(id, _)| id).collect();
    let expected: Vec<_> = (23_700..23_710)
        .map(|id| Some(Value::Integer(id)))
        .collect();
    assert_eq!(ids, expected);
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC LIMIT 10 OFFSET 295",
        "SELECT id, at FROM t ORDER BY at LIMIT 7 OFFSET 299",
    ] {
        assert!(same(&runtime, sql, "equal values").1, "{sql}");
    }
}

#[test]
fn a_row_without_the_column_comes_first_again() {
    let directory = tempfile::tempdir().expect("directory");
    drop(table_with_times(&directory, 12_000));
    // The rows on disk prove it once, a later row withdraws the proof.
    let runtime = open(&directory);
    assert!(same(&runtime, NEWEST, "proven").1);
    run(&runtime, "INSERT INTO t (id, kind) VALUES (90000, 1)");
    for state in ["new row", "on disk"] {
        let (newest, _) = same(&runtime, NEWEST, state);
        assert_eq!(newest[0].0, Some(Value::Integer(90_000)), "{state}");
        let last = "SELECT id, at FROM t ORDER BY at DESC NULLS LAST LIMIT 10";
        assert!(same(&runtime, last, state).1, "{state}");
        runtime.flush().expect("checkpoint");
    }
}

#[test]
fn another_index_with_few_rows_goes_first() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = table_with_times(&directory, 12_000);
    run(&runtime, "CREATE INDEX t_kind ON t (kind) USING BTREE");
    run(&runtime, "UPDATE t SET kind = 77 WHERE id < 50");
    runtime.flush().expect("checkpoint");
    let newest =
        |kind: u32| format!("SELECT id, at FROM t WHERE kind = {kind} ORDER BY at DESC LIMIT 5");
    assert!(!same(&runtime, &newest(77), "50 rows").1);
    assert!(same(&runtime, &newest(3), "one row in twenty").1);
}

#[test]
fn an_open_transaction_sees_its_own_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = table_with_times(&directory, 12_000);
    let newest = |state| {
        let (rows, _) = same(&runtime, NEWEST, state);
        rows[0].0.clone()
    };
    run(&runtime, "BEGIN");
    run(
        &runtime,
        "INSERT INTO t (id, kind, at) VALUES (90000, 1, 500)",
    );
    run(&runtime, "DELETE FROM t WHERE id = 11700");
    run(&runtime, "UPDATE t SET at = 400 WHERE id = 3");
    assert_eq!(newest("open"), Some(Value::Integer(90_000)));
    run(&runtime, "ROLLBACK");
    assert_eq!(newest("rolled back"), Some(Value::Integer(11_700)));
}

#[test]
fn a_cursor_after_reopen_tracks_commits_and_rollbacks() {
    let directory = tempfile::tempdir().expect("directory");
    drop(table_with_times(&directory, 24_000));
    let open_again = || {
        let runtime = open(&directory);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        runtime
    };
    let runtime = open_again();
    // The stored keys end at 79, with 300 rows sharing each key.
    let cursor = "SELECT id, at FROM t WHERE at < 81 ORDER BY at DESC LIMIT 10";
    let check = |db: &RedDBRuntime, sql: &str, first: i64, state: &str| {
        let (page, used) = same(db, sql, state);
        assert_eq!(page.len(), 10, "{state}");
        assert_eq!(page[0].0, Some(Value::Integer(first)), "{state}");
        used
    };
    assert!(check(&runtime, NEWEST, 23_700, "first read after reopen"));
    assert!(check(&runtime, cursor, 23_700, "cursor before insert"));
    run(
        &runtime,
        "INSERT INTO t (id, kind, at) VALUES (90000, 1, 80)",
    );
    check(&runtime, cursor, 90_000, "committed insert");
    run(&runtime, "BEGIN");
    run(&runtime, "DELETE FROM t WHERE id = 90000");
    run(
        &runtime,
        "INSERT INTO t (id, kind, at) VALUES (90001, 1, 81)",
    );
    check(&runtime, NEWEST, 90_001, "own insert");
    check(
        &runtime,
        cursor,
        23_700,
        "strict upper bound and own delete",
    );
    run(&runtime, "ROLLBACK");
    check(&runtime, NEWEST, 90_000, "rolled back insert");
    check(&runtime, cursor, 90_000, "rolled back delete");
    runtime.flush().expect("checkpoint after rollback");
    drop(runtime);
    let runtime = open_again();
    assert!(check(&runtime, cursor, 90_000, "cursor after restart"));
    let end = "SELECT id, at FROM t WHERE at < 0 ORDER BY at DESC LIMIT 10";
    assert!(same(&runtime, end, "end of range").0.is_empty());
}

#[test]
fn every_tenant_gets_its_own_newest_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory);
    run(
        &runtime,
        "CREATE TABLE t (id INTEGER, org TEXT, at INTEGER) TENANT BY (org)",
    );
    run(&runtime, "CREATE INDEX t_at ON t (at) USING BTREE");
    for (org, first) in [("a", 0), ("b", 1), ("rare", 2)] {
        run(&runtime, &format!("SET TENANT '{org}'"));
        let step = if org == "rare" { 900 } else { 3 };
        let values: Vec<_> = (first..3_000)
            .step_by(step)
            .map(|id| format!("({id}, {})", id / 10))
            .collect();
        for part in values.chunks(500) {
            run(
                &runtime,
                &format!("INSERT INTO t (id, at) VALUES {}", part.join(", ")),
            );
        }
    }
    runtime.flush().expect("checkpoint");
    for (org, newest) in [("a", 2_997), ("b", 2_998), ("rare", 2_702)] {
        run(&runtime, &format!("SET TENANT '{org}'"));
        let (rows, _) = same(&runtime, NEWEST, org);
        let highest = rows.iter().filter_map(|(id, _)| match id {
            Some(Value::Integer(id)) => Some(*id),
            _ => None,
        });
        assert_eq!(highest.max(), Some(newest), "{org}");
    }
}
