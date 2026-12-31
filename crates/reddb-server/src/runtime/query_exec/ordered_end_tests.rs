use crate::runtime::query_budget::RequestCancellation;
use crate::storage::EntityId;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::cell::{Cell, RefCell};

thread_local! {
    pub(super) static READS: Cell<u64> = const { Cell::new(0) };
    pub(super) static OFF: Cell<bool> = const { Cell::new(false) };
    pub(super) static FULL_READS: Cell<u64> = const { Cell::new(0) };
    pub(super) static STOP_WITHOUT_MATCHES: Cell<bool> = const { Cell::new(true) };
    pub(super) static REMEMBERS: Cell<bool> = const { Cell::new(false) };
}

fn open(directory: &tempfile::TempDir) -> RedDBRuntime {
    STOP_WITHOUT_MATCHES.set(false);
    RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("end.rdb")))
        .expect("")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<(Option<Value>, Option<Value>)> {
    let answer = runtime.exec(sql);
    if !OFF.get() {
        TRACE.with_borrow_mut(|trace| {
            if let Some(trace) = trace {
                let stats = &answer.result.stats;
                trace.segments = Some((stats.segments_scanned, stats.segments_total));
            }
        });
    }
    let records = answer.result.records.iter();
    records
        .map(|record| (record.get("id").cloned(), record.get("at").cloned()))
        .collect()
}

fn same(
    runtime: &RedDBRuntime,
    sql: &str,
    state: &str,
) -> (Vec<(Option<Value>, Option<Value>)>, bool) {
    let before = READS.with(Cell::get);
    let answer = rows(runtime, sql);
    let used = READS.with(Cell::get) != before;
    let full_reads = FULL_READS.with(Cell::get);
    OFF.with(|off| off.set(true));
    let expected = rows(runtime, &sql.replace("SELECT id, at", "SELECT  id,  at"));
    OFF.with(|off| off.set(false));
    assert_eq!(answer, expected);
    assert!(!used || FULL_READS.with(Cell::get) != full_reads);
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
fn an_index_end_answers_as_the_full_read_does_for_numbers() {
    index_end_answers_as_the_full_read("every row", "INTEGER", "2500", |random, _| {
        Some(random.below(5_000).to_string())
    });
}

#[test]
fn an_index_end_answers_as_the_full_read_does_for_numbers_that_are_never_null() {
    index_end_answers_as_the_full_read("not null", "INTEGER NOT NULL", "50", |random, _| {
        Some(random.below(100).to_string())
    });
}

#[test]
fn an_index_end_answers_as_the_full_read_does_for_nulls() {
    index_end_answers_as_the_full_read("nulls", "INTEGER", "2500", |random, _| {
        Some(match random.below(50) {
            0 => "NULL".into(),
            _ => random.below(5_000).to_string(),
        })
    });
}

#[test]
fn an_index_end_answers_as_the_full_read_does_for_rows_without_a_value() {
    index_end_answers_as_the_full_read("left out", "INTEGER", "2500", |random, _| {
        (random.below(50) != 0).then(|| random.below(5_000).to_string())
    });
}

#[test]
fn an_index_end_answers_as_the_full_read_does_for_decimals() {
    index_end_answers_as_the_full_read("float", "FLOAT", "0.0", |random, _| {
        Some(match random.below(40) {
            0 => "-0.0".into(),
            1 => "0.0".into(),
            n => format!("{}.5", i64::try_from(n * random.below(99)).unwrap() - 1_900),
        })
    });
}

#[test]
fn an_index_end_answers_as_the_full_read_does_for_text() {
    index_end_answers_as_the_full_read("text", "TEXT", "'m'", |random, _| {
        let letter = char::from(b'a' + u8::try_from(random.below(26)).unwrap());
        Some(format!(
            "'{letter}{}'",
            "é".repeat(random.below(12) as usize)
        ))
    });
}

#[test]
fn an_index_end_answers_as_the_full_read_does_for_times() {
    index_end_answers_as_the_full_read("time", "TIMESTAMP", "1700000500", |random, _| {
        Some((1_700_000_000 + random.below(1_000)).to_string())
    });
}

fn index_end_answers_as_the_full_read(name: &str, column: &str, middle: &str, at: Writes) {
    let mut random = Random(0x9E37_79B9_7F4A_7C15);
    let directory = tempfile::tempdir().expect("");
    let mut runtime = open(&directory);
    run(
        &runtime,
        &format!("CREATE TABLE t (id INTEGER, kind INTEGER, at {column})"),
    );
    run(&runtime, "CREATE INDEX t_at ON t (at) USING BTREE");
    insert(&runtime, &mut random, 0..2_500, at);
    let mut used = compare(&runtime, &mut random, middle, &format!("{name}, new"));
    runtime.flush().expect("");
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
    runtime.flush().expect("");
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
    assert!(used > 20);
}

fn table_with_times(directory: &tempfile::TempDir, rows: u64) -> RedDBRuntime {
    let runtime = open(directory);
    run(
        &runtime,
        "CREATE TABLE t (id INTEGER, kind INTEGER, at INTEGER)",
    );
    run(&runtime, "CREATE INDEX t_at ON t (at) USING BTREE");
    insert(&runtime, &mut Random(7), 0..rows, |_, id| {
        Some((id / 300).to_string())
    });
    runtime.flush().expect("");
    runtime
}

const NEWEST: &str = "SELECT id, at FROM t ORDER BY at DESC LIMIT 10";

#[test]
fn many_equal_values_at_the_border_keep_their_order() {
    let directory = tempfile::tempdir().expect("");
    let runtime = table_with_times(&directory, 24_000);
    let (newest, used) = same(&runtime, NEWEST, "equal values");
    assert!(used);
    let ids: Vec<_> = newest.into_iter().map(|(id, _)| id).collect();
    let expected: Vec<_> = (23_700..23_710)
        .map(|id| Some(Value::Integer(id)))
        .collect();
    assert_eq!(ids, expected);
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC LIMIT 10 OFFSET 295",
        "SELECT id, at FROM t ORDER BY at LIMIT 7 OFFSET 299",
    ] {
        assert!(same(&runtime, sql, "equal values").1);
    }
}

#[test]
fn a_row_without_the_column_comes_first_again() {
    let directory = tempfile::tempdir().expect("");
    drop(table_with_times(&directory, 12_000));
    let runtime = open(&directory);
    assert!(same(&runtime, NEWEST, "a value in every row").1);
    run(&runtime, "INSERT INTO t (id, kind) VALUES (90000, 1)");
    for state in ["new row", "on disk"] {
        let (newest, _) = same(&runtime, NEWEST, state);
        assert_eq!(newest[0].0, Some(Value::Integer(90_000)));
        let last = "SELECT id, at FROM t ORDER BY at DESC NULLS LAST LIMIT 10";
        assert!(same(&runtime, last, state).1);
        runtime.flush().expect("");
    }
}

#[test]
fn a_tree_of_an_older_version_hides_no_row_without_the_column() {
    let directory = tempfile::tempdir().expect("");
    crate::runtime::old_index_entries::before_the_change(|| {
        let runtime = table_with_times(&directory, 12_000);
        run(&runtime, "INSERT INTO t (id, kind) VALUES (90000, 1)");
        runtime.flush().expect("");
    });
    let runtime = open(&directory);
    let (newest, used) = same(&runtime, NEWEST, "older tree");
    assert_eq!(newest[0].0, Some(Value::Integer(90_000)));
    assert!(!used);
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC NULLS LAST LIMIT 10",
        "SELECT id, at FROM t WHERE at < 30 ORDER BY at DESC LIMIT 10",
    ] {
        assert!(same(&runtime, sql, "older tree").1);
    }
}

#[test]
fn another_index_with_few_rows_goes_first() {
    let directory = tempfile::tempdir().expect("");
    let runtime = table_with_times(&directory, 12_000);
    run(&runtime, "CREATE INDEX t_kind ON t (kind) USING BTREE");
    run(&runtime, "UPDATE t SET kind = 77 WHERE id < 50");
    runtime.flush().expect("");
    let newest =
        |kind: u32| format!("SELECT id, at FROM t WHERE kind = {kind} ORDER BY at DESC LIMIT 5");
    assert!(!same(&runtime, &newest(77), "50 rows").1);
    assert!(same(&runtime, &newest(3), "one row in twenty").1);
}

#[test]
fn an_open_transaction_sees_its_own_rows() {
    let directory = tempfile::tempdir().expect("");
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
    let directory = tempfile::tempdir().expect("");
    drop(table_with_times(&directory, 24_000));
    let open_again = || {
        let runtime = open(&directory);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        runtime
    };
    let runtime = open_again();
    let cursor = "SELECT id, at FROM t WHERE at < 81 ORDER BY at DESC LIMIT 10";
    let check = |db: &RedDBRuntime, sql: &str, first: i64, state: &str| {
        let (page, used) = same(db, sql, state);
        assert_eq!(page.len(), 10);
        assert_eq!(page[0].0, Some(Value::Integer(first)));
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
    runtime.flush().expect("");
    drop(runtime);
    let runtime = open_again();
    assert!(check(&runtime, cursor, 90_000, "cursor after restart"));
    let end = "SELECT id, at FROM t WHERE at < 0 ORDER BY at DESC LIMIT 10";
    assert!(same(&runtime, end, "end of range").0.is_empty());
}

#[test]
fn every_tenant_gets_its_own_newest_rows() {
    let directory = tempfile::tempdir().expect("");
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
    runtime.flush().expect("");
    for (org, newest) in [("a", 2_997), ("b", 2_998), ("rare", 2_702)] {
        run(&runtime, &format!("SET TENANT '{org}'"));
        let (rows, _) = same(&runtime, NEWEST, org);
        let highest = rows.iter().filter_map(|(id, _)| match id {
            Some(Value::Integer(id)) => Some(*id),
            _ => None,
        });
        assert_eq!(highest.max(), Some(newest));
    }
}

type AfterTwo = Box<dyn FnOnce(&super::OrderedEnd)>;

#[derive(Default)]
struct Trace {
    spent: Vec<usize>,
    batches: Vec<Vec<EntityId>>,
    hits: Vec<usize>,
    segments: Option<(u64, u64)>,
    dangling: bool,
    growth: Vec<usize>,
    deny_growth_at: Option<usize>,
    after_two: Option<AfterTwo>,
    invalidate_before_publish: bool,
}

thread_local! {
    static TRACE: RefCell<Option<Trace>> = const { RefCell::new(None) };
}

fn start(trace: Trace) {
    TRACE.with(|slot| assert!(slot.replace(Some(trace)).is_none()));
}

fn finish() -> Trace {
    TRACE.with(|slot| slot.take().expect(""))
}

pub(super) fn seen_growth_request(previous: usize, bytes: usize) -> usize {
    TRACE.with_borrow_mut(|trace| {
        let Some(trace) = trace else { return bytes };
        trace.growth.push(previous);
        if trace.deny_growth_at == Some(previous) {
            usize::MAX
        } else {
            bytes
        }
    })
}

pub(super) fn before_interval(ids: &mut [EntityId], spent: usize) {
    TRACE.with_borrow_mut(|trace| {
        let Some(trace) = trace else { return };
        if trace.dangling && trace.batches.len() == 2 {
            *ids.last_mut().expect("") = EntityId::new(1_000_000_000);
        }
        trace.spent.push(spent);
        trace.batches.push(ids.to_vec());
    });
}

pub(super) fn after_interval(end: &super::OrderedEnd, hits: usize) {
    let action = TRACE.with_borrow_mut(|trace| {
        let trace = trace.as_mut()?;
        trace.hits.push(hits);
        if trace.hits.len() == 2 {
            trace.after_two.take()
        } else {
            None
        }
    });
    if let Some(action) = action {
        action(end);
    }
}

pub(super) fn before_publish(end: &super::OrderedEnd) {
    TRACE.with_borrow_mut(|trace| {
        if let Some(trace) = trace {
            if std::mem::take(&mut trace.invalidate_before_publish) {
                end.invalidate_for_test();
            }
        }
    });
}

fn assert_disjoint(trace: &Trace, spent: &[usize]) {
    assert_eq!(trace.spent, spent);
    let mut ids = std::collections::HashSet::new();
    for batch in &trace.batches {
        for id in batch {
            assert!(ids.insert(*id));
        }
    }
}

fn fixture(directory: &tempfile::TempDir, count: i64, key: impl Fn(i64) -> i64) -> RedDBRuntime {
    populate(open(directory), count, key)
}

fn without_id_index(directory: &tempfile::TempDir, count: i64) -> RedDBRuntime {
    STOP_WITHOUT_MATCHES.set(false);
    let options =
        RedDBOptions::persistent(directory.path().join("end.rdb")).with_auto_index_id(false);
    populate(
        RedDBRuntime::with_options(options).expect(""),
        count,
        |id| id,
    )
}

fn populate(mut db: RedDBRuntime, count: i64, key: impl Fn(i64) -> i64) -> RedDBRuntime {
    db.stop_background_tasks_for_test();
    run(&db, "SET CONFIG runtime.result_cache.enabled = false");
    run(&db, "CREATE TABLE t (id INTEGER, kind INTEGER, at INTEGER)");
    run(&db, "CREATE INDEX t_at ON t (at) USING BTREE");
    for begin in (1..=count).step_by(500) {
        let values = (begin..=count.min(begin + 499))
            .map(|id| {
                let kind = i32::from(matches!(id, 1..=5 | 75 | 200 | 350 | 375..=392));
                format!("({id}, {kind}, {})", key(id))
            })
            .collect::<Vec<_>>()
            .join(", ");
        run(
            &db,
            &format!("INSERT INTO t (id, kind, at) VALUES {values}"),
        );
    }
    db.flush().expect("");
    db
}

const PAGE: &str = "SELECT id, at FROM t WHERE kind = 1 ORDER BY at ASC LIMIT 10 OFFSET 6";

#[test]
fn reverse_pages_stop_at_the_limit_with_and_without_a_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.stop_background_tasks_for_test();
    run(&db, "SET CONFIG runtime.result_cache.enabled = false");
    run(&db, "CREATE TABLE orders (id INT PRIMARY KEY, created INT)");
    run(&db, "CREATE INDEX orders_created ON orders (created)");
    let mut orders: Vec<_> = (1..=4_000_i64)
        .map(|id| (id, id * 7_919 % 100_000))
        .collect();
    for batch in orders.chunks(500) {
        let values = batch
            .iter()
            .map(|(id, created)| format!("({id}, {created})"))
            .collect::<Vec<_>>()
            .join(", ");
        run(
            &db,
            &format!("INSERT INTO orders (id, created) VALUES {values}"),
        );
    }
    db.flush().unwrap();
    orders.sort_unstable_by_key(|&(_, created)| std::cmp::Reverse(created));
    let check = |sql: &str, bound: i64| {
        let previous = READS.get();
        start(Trace::default());
        let answer = db.exec(sql);
        let trace = finish();
        let expected: Vec<_> = orders
            .iter()
            .filter(|&&(_, created)| created < bound)
            .take(10)
            .map(|&(id, created)| (Value::Integer(id), Value::Integer(created)))
            .collect();
        let actual: Vec<_> = answer
            .result
            .records
            .iter()
            .map(|row| {
                (
                    row.get("id").unwrap().clone(),
                    row.get("created").unwrap().clone(),
                )
            })
            .collect();
        assert_eq!(actual, expected);
        assert_eq!(READS.get(), previous + 1);
        assert_disjoint(&trace, &[10]);
        assert_eq!(trace.hits, [10]);
    };
    check(
        "SELECT id, created FROM orders ORDER BY created DESC LIMIT 10",
        100_000,
    );
    for k in [0, 1, 7, 14, 199, 200, 201, 202] {
        let bound = (k * 7_001 + 500) % 100_000;
        let sql = format!(
            "SELECT id, created FROM orders WHERE created < {bound} ORDER BY created DESC LIMIT 10"
        );
        check(&sql, bound);
    }
}

#[test]
fn reverse_cursor_keeps_the_entire_last_group() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 4_096, |id| match id {
        4_080..=4_087 => 4_080,
        _ => id,
    });
    let sql = "SELECT id, at FROM t WHERE at < 4096 ORDER BY at DESC LIMIT 10";
    start(Trace::default());
    let (page, used) = same(&db, sql, "cursor stops inside the last key");
    let trace = finish();
    assert!(used);
    assert_disjoint(&trace, &[16]);
    assert_eq!(trace.hits, [16]);
    assert_eq!(page[8].0, Some(Value::Integer(4_080)));
    assert_eq!(page[9].0, Some(Value::Integer(4_081)));
}

#[test]
fn reverse_cursor_breaks_ties_by_scan_position_even_when_user_ids_decrease() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.stop_background_tasks_for_test();
    run(&db, "SET CONFIG runtime.result_cache.enabled = false");
    run(&db, "CREATE TABLE t (id INTEGER, at INTEGER)");
    run(&db, "CREATE INDEX t_at ON t (at) USING BTREE");
    run(
        &db,
        "INSERT INTO t (id, at) VALUES (99, 8), (2, 8), (3, 9), (4, 7)",
    );
    let padding = (100..600)
        .map(|id| format!("({id}, 0)"))
        .collect::<Vec<_>>()
        .join(", ");
    run(&db, &format!("INSERT INTO t (id, at) VALUES {padding}"));
    db.flush().expect("");
    for (suffix, expected) in [("LIMIT 1", 99), ("LIMIT 1 OFFSET 1", 2)] {
        let sql = format!("SELECT id, at FROM t WHERE at < 9 ORDER BY at DESC {suffix}");
        start(Trace::default());
        let (page, used) = same(&db, &sql, "physical order inside a reverse tie");
        let trace = finish();
        assert!(used);
        assert_disjoint(&trace, &[2]);
        assert_eq!(
            page,
            [(Some(Value::Integer(expected)), Some(Value::Integer(8)))]
        );
    }
}

#[test]
fn reverse_page_invalidated_after_projection_is_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 4_096, |id| id);
    let sql = "SELECT id, at FROM t WHERE at < 4096 ORDER BY at DESC LIMIT 10";
    start(Trace {
        invalidate_before_publish: true,
        ..Trace::default()
    });
    let (page, used) = same(&db, sql, "generation changed after projection");
    let trace = finish();
    assert!(!trace.invalidate_before_publish);
    assert!(!used);
    assert_disjoint(&trace, &[10]);
    assert_eq!(trace.hits, [10]);
    assert_eq!(page.len(), 10);
    assert_eq!(page[0].0, Some(Value::Integer(4_095)));
    assert_eq!(page[9].0, Some(Value::Integer(4_086)));
}

#[test]
fn reverse_page_continues_when_a_disk_key_moved_out_of_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 4_096, |id| id);
    run(&db, "UPDATE t SET at = 0 WHERE id = 4096");
    start(Trace::default());
    let (page, used) = same(&db, NEWEST, "superseded newest posting");
    let trace = finish();
    assert!(used);
    assert_disjoint(&trace, &[10, 18]);
    assert_eq!(trace.hits, [9, 8]);
    let expected: Vec<_> = (4_086..=4_095)
        .rev()
        .map(|id| (Some(Value::Integer(id)), Some(Value::Integer(id))))
        .collect();
    assert_eq!(page, expected);
}

#[test]
fn disjoint_row_75_tie_preserves_offset_in_both_directions() {
    for sign in [1, -1] {
        let dir = tempfile::tempdir().unwrap();
        let db = fixture(&dir, 100_000, |id| {
            sign * if (75..=374).contains(&id) { 75 } else { id }
        });
        let sql = if sign == 1 {
            PAGE.to_string()
        } else {
            PAGE.replace("ASC", "DESC")
        };
        start(Trace::default());
        let (page, used) = same(&db, &sql, "row 75");
        let trace = finish();
        assert!(used);
        assert_disjoint(&trace, &[24, 374, 528]);
        assert_eq!(trace.hits, [5, 3, 18]);
        assert_eq!(
            trace.batches.iter().map(Vec::len).collect::<Vec<_>>(),
            [24, 350, 154]
        );
        let expected =
            [200, 350, 375, 376, 377, 378, 379, 380, 381, 382].map(|id| Some(Value::Integer(id)));
        assert_eq!(
            page.into_iter().map(|row| row.0).collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn disjoint_all_equal_cannot_bypass_the_posting_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 4_096, |_| 1);
    start(Trace::default());
    let (page, used) = same(&db, PAGE, "one oversized key");
    let trace = finish();
    assert!(!used);
    assert_eq!(page.len(), 10);
    assert_disjoint(&trace, &[]);
}

#[test]
fn a_reverse_page_without_a_match_stops_at_its_limit() {
    let parts: [(i64, &[usize], &[usize]); 4] = [
        (512, &[], &[18]),
        (4_096, &[8], &[18, 74]),
        (20_000, &[18, 39], &[18, 74, 522]),
        (36_000, &[18, 70], &[18, 74, 522, 1_034]),
    ];
    for (rows, server, any_page) in parts {
        let dir = tempfile::tempdir().unwrap();
        let db = fixture(&dir, rows, |id| id);
        let cursor = format!("at < {} AND kind = 5", rows - 100);
        for (stop, spent) in [(true, server), (false, any_page)] {
            STOP_WITHOUT_MATCHES.set(stop);
            for condition in ["kind = 5", &cursor] {
                let sql =
                    format!("SELECT id, at FROM t WHERE {condition} ORDER BY at DESC LIMIT 10");
                start(Trace::default());
                let (page, used) = same(&db, &sql, &format!("{rows} rows"));
                let trace = finish();
                assert!(page.is_empty() && !used);
                assert_disjoint(&trace, spent);
                assert_eq!(trace.hits, vec![0; spent.len()]);
                let read: usize = trace.batches.iter().map(Vec::len).sum();
                assert_eq!(read, spent.last().copied().unwrap_or(0));
            }
        }
    }
}

#[test]
fn a_page_without_a_match_spares_the_next_ones_the_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let db = without_id_index(&dir, 20_000);
    STOP_WITHOUT_MATCHES.set(true);
    REMEMBERS.set(true);
    let page = |condition: &str, spent: &[usize]| {
        let sql = format!("SELECT id, at FROM t WHERE {condition} ORDER BY at DESC LIMIT 10");
        start(Trace::default());
        let (_, used) = same(&db, &sql, condition);
        assert_disjoint(&finish(), spent);
        used
    };
    for _ in 0..2 {
        assert!(!page("kind = 5", &[18, 39]));
        for value in 6..13 {
            assert!(!page(&format!("kind = {value}"), &[]));
        }
    }
    assert!(!page("kind = 5", &[18, 39]));
    assert!(!page("kind = 5 AND id > 0", &[18, 39]));
    assert!(
        same(
            &db,
            "SELECT id, at FROM t ORDER BY at DESC LIMIT 10",
            "no condition"
        )
        .1
    );
    assert!(page("id > 0", &[18]));
    assert!(page("id > 0", &[18]));
    REMEMBERS.set(false);
}

#[test]
fn a_page_with_matches_reads_beyond_the_early_stop() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.stop_background_tasks_for_test();
    run(&db, "SET CONFIG runtime.result_cache.enabled = false");
    run(&db, "CREATE TABLE t (id INTEGER, kind INTEGER, at INTEGER)");
    run(&db, "CREATE INDEX t_at ON t (at) USING BTREE");
    insert(&db, &mut Random(7), 0..36_000, |_, id| Some(id.to_string()));
    db.flush().expect("");
    STOP_WITHOUT_MATCHES.set(true);
    let cases: [(&str, &[usize], &[usize]); 3] = [
        ("kind <> 3", &[18], &[17]),
        ("kind = 5", &[18, 70, 74, 522], &[0, 3, 0, 19]),
        ("kind = 99", &[18, 70], &[0, 0]),
    ];
    for (condition, spent, hits) in cases {
        let sql = format!("SELECT id, at FROM t WHERE {condition} ORDER BY at DESC LIMIT 10");
        start(Trace::default());
        let (page, used) = same(&db, &sql, condition);
        let trace = finish();
        assert_eq!(used, !page.is_empty());
        assert_disjoint(&trace, spent);
        assert_eq!(trace.hits, hits);
    }
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    db.stop_background_tasks_for_test();
    run(&db, "SET CONFIG runtime.result_cache.enabled = false");
    run(&db, "CREATE TABLE t (id INTEGER, kind INTEGER, at INTEGER)");
    run(&db, "CREATE INDEX t_at ON t (at) USING BTREE");
    insert(&db, &mut Random(7), 0..5_000, |_, id| Some(id.to_string()));
    db.flush().expect("");
    STOP_WITHOUT_MATCHES.set(true);
    let sql = "SELECT id, at FROM t WHERE kind < 2 ORDER BY at DESC LIMIT 10";
    start(Trace::default());
    let (_, used) = same(&db, sql, "one row in ten matches");
    let trace = finish();
    assert!(used);
    assert_disjoint(&trace, &[9, 18, 74, 156]);
    assert_eq!(trace.hits, [2, 0, 6, 7]);
    let small_dir = tempfile::tempdir().unwrap();
    let small = fixture(&small_dir, 512, |id| id);
    STOP_WITHOUT_MATCHES.set(true);
    for (sql, expected) in [
        ("SELECT id, at FROM t ORDER BY at NULLS LAST LIMIT 10", true),
        (
            "SELECT id, at FROM t WHERE at >= 9 ORDER BY at LIMIT 10",
            true,
        ),
        (
            "SELECT id, at FROM t WHERE at >= 9 AND kind = 0 ORDER BY at LIMIT 10",
            false,
        ),
    ] {
        assert_eq!(same(&small, sql, "small table").1, expected);
    }
}

#[test]
fn disjoint_full_overlay_tie_and_cumulative_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 36_000, |id| id);
    let miss = "SELECT id, at FROM t WHERE kind = 5 ORDER BY at DESC LIMIT 10";
    start(Trace::default());
    let (page, used) = same(&db, miss, "empty residual on a reverse page");
    let trace = finish();
    assert!(page.is_empty() && !used);
    assert_disjoint(&trace, &[18, 74, 522, 1034]);
    assert_eq!(trace.hits, [0; 4]);
    let absent = PAGE.replace("kind = 1", "kind = 7");
    start(Trace::default());
    assert!(!same(&db, &absent, "all four targets").1);
    assert_disjoint(&finish(), &[24, 80, 528, 1040]);
    let values = (40_001..=40_100)
        .map(|id| format!("({id}, 0, 10)"))
        .collect::<Vec<_>>()
        .join(", ");
    run(
        &db,
        &format!("INSERT INTO t (id, kind, at) VALUES {values}"),
    );
    start(Trace::default());
    assert!(same(&db, PAGE, "overlay crosses both initial targets").1);
    let trace = finish();
    assert_disjoint(&trace, &[110, 528]);
    assert_eq!(trace.hits, [5, 21]);
    start(Trace::default());
    let (page, used) = same(&db, &absent, "no matches");
    let trace = finish();
    assert!(page.is_empty() && !used);
    assert_disjoint(&trace, &[110, 528, 1040]);
    assert_eq!(trace.hits, [0, 0, 0]);
}

#[test]
fn disjoint_limits_apply_to_the_whole_page_including_the_last_tie() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 20_000, |id| {
        if (500..=650).contains(&id) {
            500
        } else {
            id
        }
    });
    start(Trace::default());
    assert!(!same(&db, PAGE, "last group exceeds the remaining posting budget").1);
    assert_disjoint(&finish(), &[24, 80]);
    let reverse = PAGE.replace("ASC", "DESC");
    run(
        &db,
        "SET CONFIG stream.executor.max_materialized_rows = 500",
    );
    start(Trace::default());
    assert!(!same(&db, &reverse, "cumulative sort guard").1);
    assert_disjoint(&finish(), &[24, 80]);
}

#[test]
fn disjoint_nulls_and_strict_bounds_require_a_complete_answer() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 16, |id| id);
    let values = (17..=320)
        .map(|id| format!("({id}, 1, NULL)"))
        .collect::<Vec<_>>()
        .join(", ");
    run(
        &db,
        &format!("INSERT INTO t (id, kind, at) VALUES {values}"),
    );
    let sql = "SELECT id, at FROM t WHERE kind = 1 ORDER BY at ASC NULLS LAST LIMIT 10";
    start(Trace::default());
    let (page, used) = same(&db, sql, "unread nulls after non-null keys");
    let trace = finish();
    assert!(!used);
    assert_eq!(page.len(), 10);
    assert_disjoint(&trace, &[16]);
    assert_eq!(trace.hits, [5]);
    assert!(!same(&db, &sql.replace("LAST", "FIRST"), "leading nulls").1);
    let clean_dir = tempfile::tempdir().unwrap();
    let clean = fixture(&clean_dir, 512, |id| id);
    let bounded = sql.replace("kind = 1", "kind = 1 AND at > 1 AND at < 5");
    let (page, used) = same(&clean, &bounded, "strictly bounded");
    assert!(used);
    assert_eq!(
        page.iter().map(|row| row.0.clone()).collect::<Vec<_>>(),
        [2, 3, 4].map(|id| Some(Value::Integer(id)))
    );
}

#[test]
fn disjoint_dangling_id_or_retired_generation_discards_the_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 20_000, |id| id);
    start(Trace {
        dangling: true,
        ..Trace::default()
    });
    assert!(!same(&db, PAGE, "missing ID during materialization").1);
    let trace = finish();
    assert_disjoint(&trace, &[24, 80, 528]);
    assert_eq!(trace.hits, [5, 1, 0]);
    start(Trace {
        after_two: Some(Box::new(|end| end.invalidate_for_test())),
        ..Trace::default()
    });
    assert!(!same(&db, PAGE, "checkpoint generation changed").1);
    let trace = finish();
    assert_disjoint(&trace, &[24, 80]);
    assert_eq!(trace.hits, [5, 1]);
}

#[test]
fn disjoint_write_after_two_intervals_preserves_the_statement_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 20_000, |id| id);
    let before = rows(&db, PAGE);
    let writer = db.clone();
    let previous = READS.get();
    start(Trace {
        after_two: Some(Box::new(move |_| {
            let (tx, rx) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                run(&writer, "INSERT INTO t (id, kind, at) VALUES (40000, 1, 0)");
                tx.send(()).unwrap();
            });
            rx.recv_timeout(std::time::Duration::from_secs(10))
                .expect("");
            worker.join().unwrap();
        })),
        ..Trace::default()
    });
    let page = rows(&db, PAGE);
    let trace = finish();
    assert_disjoint(&trace, &[24, 80]);
    assert_eq!(trace.hits, [5, 1]);
    assert_eq!(READS.get(), previous);
    assert_eq!(page, before);
    let (later, _) = same(&db, PAGE, "committed change on next statement");
    assert_ne!(later, before);
    assert_eq!(later[0].0, Some(Value::Integer(75)));
}

#[test]
fn disjoint_cancellation_after_two_intervals_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir, 20_000, |id| id);
    let token = RequestCancellation::new();
    let guard = token.install();
    start(Trace {
        after_two: Some(Box::new(move |_| token.cancel())),
        ..Trace::default()
    });
    let result = db.execute_query(PAGE);
    drop(guard);
    let trace = finish();
    assert_disjoint(&trace, &[24, 80]);
    let Err(error) = result else { panic!() };
    let error = error.to_string();
    assert!(error.contains("query_cancelled"));
}

fn id_range_read(
    db: &RedDBRuntime,
    sql: &str,
    auto_id: bool,
    trace: Trace,
) -> (Vec<(Option<Value>, Option<Value>)>, bool, Trace) {
    use crate::runtime::index_store::IndexMethodKind::{BTree, Hash};
    let indexes = db.index_store_ref();
    let registry = indexes.list_indices("t");
    let mut expected = vec![("t_at", "at", BTree)];
    if auto_id {
        expected.push(("idx_id", "id", Hash));
    }
    assert_eq!(registry.len(), expected.len());
    for (name, column, method) in expected {
        assert!(registry.iter().any(|index| {
            index.name == name && index.columns == [column] && index.method == method
        }));
    }
    let reddb_rql::ast::QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query
    else {
        panic!("{sql}");
    };
    let plan = super::plan(&db.db(), &query, indexes);
    let planned = plan.as_ref().map(|(end, _)| end.index_name());
    let full_reads = FULL_READS.get();
    start(trace);
    let (page, used) = same(db, sql, "id range");
    let trace = finish();
    let (scanned, total) = trace.segments.expect("");
    let sizes = trace.batches.iter().map(Vec::len).collect::<Vec<_>>();
    println!(
        "{sql} registry={registry:?} plan={planned:?} used={used} segments={scanned}/{total} \
         spent={:?} batches={sizes:?} hits={:?} growth={:?} page={page:?}",
        trace.spent, trace.hits, trace.growth
    );
    assert_eq!(planned, (!auto_id).then_some("t_at"));
    assert!(FULL_READS.get() > full_reads);
    if auto_id {
        assert!(!used);
        assert_disjoint(&trace, &[]);
        assert!(trace.batches.is_empty() && trace.hits.is_empty() && trace.growth.is_empty());
    }
    (page, used, trace)
}

#[test]
fn disjoint_late_hit_admits_ids_even_with_no_earlier_matches() {
    use crate::storage::memory_pools::MemoryPool;
    let sql = "SELECT id, at FROM t WHERE kind = 1 AND id >= 375 ORDER BY at ASC LIMIT 10";
    let control = {
        let dir = tempfile::tempdir().unwrap();
        let db = fixture(&dir, 20_000, |id| id);
        let baseline = db.memory_accounting().used_bytes(MemoryPool::QueryBuffers);
        start(Trace::default());
        assert!(same(&db, NEWEST, "default one interval").1);
        let trace = finish();
        assert_disjoint(&trace, &[10]);
        assert!(trace.growth.is_empty());
        assert_eq!(
            db.memory_accounting().used_bytes(MemoryPool::QueryBuffers),
            baseline
        );
        let control = id_range_read(&db, sql, true, Trace::default()).0;
        assert_eq!(
            db.memory_accounting().used_bytes(MemoryPool::QueryBuffers),
            baseline
        );
        control
    };
    let dir = tempfile::tempdir().unwrap();
    let db = without_id_index(&dir, 20_000);
    let charged = || db.memory_accounting().used_bytes(MemoryPool::QueryBuffers);
    let baseline = charged();
    start(Trace::default());
    assert!(same(&db, NEWEST, "one interval").1);
    let trace = finish();
    assert_disjoint(&trace, &[10]);
    assert!(trace.growth.is_empty());
    assert_eq!(charged(), baseline);
    let (expected, used, trace) = id_range_read(&db, sql, false, Trace::default());
    assert_eq!(expected, control);
    assert!(used);
    assert_disjoint(&trace, &[18, 74, 522]);
    assert_eq!(trace.hits, [0, 0, 18]);
    assert_eq!(trace.growth, [18, 74]);
    assert_eq!(
        expected.iter().map(|row| row.0.clone()).collect::<Vec<_>>(),
        (375..385)
            .map(|id| Some(Value::Integer(id)))
            .collect::<Vec<_>>()
    );
    assert_eq!(charged(), baseline);
    let (fallback, used, trace) = id_range_read(
        &db,
        sql,
        false,
        Trace {
            deny_growth_at: Some(74),
            ..Trace::default()
        },
    );
    assert!(!used);
    assert_disjoint(&trace, &[18, 74]);
    assert_eq!(trace.hits, [0, 0]);
    assert_eq!(trace.growth, [18, 74]);
    assert_eq!(fallback, expected);
    assert_eq!(charged(), baseline);
}

#[test]
fn disjoint_touched_disk_posting_and_replacement_both_count() {
    let consecutive = |first: i64| {
        (first..first + 10)
            .map(|id| (Some(Value::Integer(id)), Some(Value::Integer(id))))
            .collect::<Vec<_>>()
    };
    let update = "UPDATE t SET at = 45 WHERE id = 46";
    let sql = "SELECT id, at FROM t WHERE id >= 26 ORDER BY at ASC LIMIT 10 OFFSET 5";
    let over = sql.replace("OFFSET 5", "OFFSET 6");
    let (control, control_over) = {
        let dir = tempfile::tempdir().unwrap();
        let db = fixture(&dir, 2_560, |id| id);
        run(&db, update);
        (
            id_range_read(&db, sql, true, Trace::default()).0,
            id_range_read(&db, &over, true, Trace::default()).0,
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let db = without_id_index(&dir, 2_560);
    run(&db, update);
    let (page, used, trace) = id_range_read(&db, sql, false, Trace::default());
    assert_eq!(page, control);
    assert_eq!(page, consecutive(31));
    assert!(used);
    assert_disjoint(&trace, &[23, 80]);
    assert_eq!(trace.batches[0].len(), 23);
    assert_eq!(trace.batches[1].len(), 56);
    assert_eq!(trace.hits, [0, 54]);
    let (page, used, trace) = id_range_read(&db, &over, false, Trace::default());
    assert_eq!(page, control_over);
    assert_eq!(page, consecutive(32));
    assert!(!used);
    assert_eq!(page.len(), 10);
    assert_disjoint(&trace, &[24]);
}

#[test]
fn composite_prefix_btree_serves_ordered_end_for_equality_and_is_null_prefixes() {
    let directory = tempfile::tempdir().expect("directory");
    let mut runtime = open(&directory);
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(
        &runtime,
        "CREATE TABLE events (\
            id INTEGER, \
            stream_id TEXT, \
            stream_version INTEGER, \
            kind TEXT, \
            payload TEXT\
        )",
    );
    run(
        &runtime,
        "CREATE INDEX idx_ev_stream_hash ON events (stream_id) USING HASH",
    );
    run(
        &runtime,
        "CREATE INDEX idx_ev_stream_ver ON events (stream_id, stream_version) USING BTREE",
    );
    let mut values = Vec::new();
    let mut id = 1_i64;
    for stream in ["s-1", "s-2", "s-3"] {
        for ver in 1..=200_i64 {
            let kind = if ver % 5 == 0 { "keep" } else { "skip" };
            values.push(format!("({id}, '{stream}', {ver}, '{kind}', 'p-{id}')"));
            id += 1;
        }
    }
    for chunk in values.chunks(200) {
        run(
            &runtime,
            &format!(
                "INSERT INTO events (id, stream_id, stream_version, kind, payload) VALUES {}",
                chunk.join(", ")
            ),
        );
    }
    let check_events = |rt: &RedDBRuntime, label: &str| {
        for sql in [
            "SELECT id, stream_version AS at, payload FROM events WHERE stream_id = 's-2' ORDER BY stream_version DESC LIMIT 1",
            "SELECT id, stream_version AS at, payload FROM events WHERE stream_id = 's-2' ORDER BY stream_version ASC LIMIT 5",
            "SELECT id, stream_version AS at, payload FROM events WHERE stream_id = 's-2' AND stream_version < 150 ORDER BY stream_version DESC LIMIT 3",
            "SELECT id, stream_version AS at, payload FROM events WHERE stream_id = 's-2' AND kind = 'keep' ORDER BY stream_version DESC LIMIT 2",
        ] {
            let before = READS.with(Cell::get);
            let actual = rows(rt, sql);
            let used = READS.with(Cell::get) != before;
            OFF.with(|off| off.set(true));
            let expected = rows(rt, &sql.replace("SELECT id,", "SELECT  id,"));
            OFF.with(|off| off.set(false));
            assert_eq!(actual, expected, "{label}: {sql}");
            assert!(used, "{label}: expected composite OrderedEnd for {sql}");
        }
    };
    check_events(&runtime, "in-memory");
    runtime.flush().expect("checkpoint events");
    check_events(&runtime, "checkpointed");
    run(
        &runtime,
        "INSERT INTO events (id, stream_id, stream_version, kind, payload) VALUES (9001, 's-2', 250, 'keep', 'new-top')",
    );
    run(
        &runtime,
        "DELETE FROM events WHERE stream_id = 's-2' AND stream_version = 200",
    );
    run(
        &runtime,
        "UPDATE events SET stream_version = 249, kind = 'keep' WHERE stream_id = 's-2' AND stream_version = 199",
    );
    check_events(&runtime, "overlay-mutated");
    runtime.flush().expect("checkpoint mutated events");
    drop(runtime);
    runtime = open(&directory);
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    check_events(&runtime, "reopened");
    run(
        &runtime,
        "CREATE TABLE threads (\
            id INTEGER, \
            deleted_at TEXT, \
            archived_at TEXT, \
            active_order_key INTEGER, \
            title TEXT\
        )",
    );
    run(
        &runtime,
        "CREATE INDEX idx_threads_active ON threads (deleted_at, archived_at, active_order_key) USING BTREE",
    );
    let mut thread_vals = Vec::new();
    for tid in 1..=350_i64 {
        let deleted = if tid % 10 == 0 {
            "'2026-01-01'"
        } else {
            "NULL"
        };
        let archived = if tid % 7 == 0 { "'2026-01-02'" } else { "NULL" };
        thread_vals.push(format!(
            "({tid}, {deleted}, {archived}, {}, 'title-{tid}')",
            tid * 10
        ));
    }
    run(
        &runtime,
        &format!(
            "INSERT INTO threads (id, deleted_at, archived_at, active_order_key, title) VALUES {}",
            thread_vals.join(", ")
        ),
    );
    runtime.flush().expect("checkpoint threads");
    let active_sql = "SELECT id, active_order_key AS at, title FROM threads \
                      WHERE deleted_at IS NULL AND archived_at IS NULL \
                      ORDER BY active_order_key DESC LIMIT 15";
    let before = READS.with(Cell::get);
    let actual = rows(&runtime, active_sql);
    let used = READS.with(Cell::get) != before;
    OFF.with(|off| off.set(true));
    let expected = rows(&runtime, &active_sql.replace("SELECT id,", "SELECT  id,"));
    OFF.with(|off| off.set(false));
    assert_eq!(actual, expected, "IS NULL composite prefix parity");
    assert!(used, "expected composite OrderedEnd for IS NULL prefix");
    assert_eq!(actual.len(), 15);
}

#[test]
fn ordered_end_and_expression_selects_produce_uniform_columnar_records_without_overflow() {
    let dir = tempfile::tempdir().expect("invariant: tempdir");
    let db = fixture(&dir, 512, |id| id);

    let assert_columnar = |records: &[crate::storage::query::unified::UnifiedRecord], sql: &str| {
        assert!(!records.is_empty(), "expected non-empty result for {sql}");
        let first_schema = records[0]
            .columnar_schema()
            .unwrap_or_else(|| panic!("expected columnar schema for {sql}"));
        for rec in records {
            assert!(
                rec.overflow().is_none(),
                "expected no overflow allocation for {sql}"
            );
            let schema = rec
                .columnar_schema()
                .unwrap_or_else(|| panic!("expected columnar schema on every row for {sql}"));
            assert!(
                std::sync::Arc::ptr_eq(schema, first_schema),
                "expected shared Arc columnar schema across rows for {sql}"
            );
            assert_eq!(rec.schema_values().len(), schema.len());
        }
    };

    let ordered_end_sql = "SELECT id, at AS ts, kind FROM t ORDER BY at DESC LIMIT 12";
    let before = READS.with(Cell::get);
    let ordered_res = db
        .execute_query(ordered_end_sql)
        .expect("invariant: ordered_end query succeeds");
    assert_ne!(
        READS.with(Cell::get),
        before,
        "expected OrderedEnd path for {ordered_end_sql}"
    );
    assert_eq!(ordered_res.result.records.len(), 12);
    assert_columnar(&ordered_res.result.records, ordered_end_sql);
    assert_eq!(
        ordered_res.result.records[0].get("ts"),
        Some(&Value::Integer(512))
    );

    let expr_sql = "SELECT id, at AS ts, id + 1 AS next_id FROM t ORDER BY at DESC LIMIT 12";
    let expr_res = db
        .execute_query(expr_sql)
        .expect("invariant: expression query succeeds");
    assert_eq!(expr_res.result.records.len(), 12);
    assert_columnar(&expr_res.result.records, expr_sql);
    assert_eq!(
        expr_res.result.records[0].get("next_id"),
        Some(&Value::Integer(513))
    );

    for sql in [
        "SELECT id AS x, at AS x, kind FROM t LIMIT 10",
        "SELECT id, id * 2 AS doubled FROM t LIMIT 15",
        "SELECT * FROM t LIMIT 10",
    ] {
        let res = db
            .execute_query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_columnar(&res.result.records, sql);
    }

    let dup_res = db
        .execute_query("SELECT id AS x, at + 100 AS x FROM t WHERE id = 5")
        .expect("invariant: duplicate output alias query succeeds");
    assert_eq!(dup_res.result.records.len(), 1);
    assert_columnar(&dup_res.result.records, "duplicate alias query");
    assert_eq!(
        dup_res.result.records[0].get("x"),
        Some(&Value::Integer(105))
    );
}

#[test]
fn multi_prefix_in_btree_serves_ordered_end_with_ties_nulls_overlay_and_residuals() {
    let directory = tempfile::tempdir().expect("directory");
    let mut runtime = open(&directory);
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(
        &runtime,
        "CREATE TABLE threads (\
            id INTEGER, \
            project_id TEXT, \
            updated_at INTEGER, \
            kind TEXT, \
            payload TEXT\
        )",
    );
    run(
        &runtime,
        "CREATE INDEX idx_threads_proj_upd ON threads (project_id, updated_at) USING BTREE",
    );
    let projects = ["p-a", "p-b", "p-c", "p-d", "p-e", "p-f"];
    let mut values = Vec::new();
    for id in 1..=2_400_i64 {
        let project = projects[(id as usize) % projects.len()];
        let kind = if id % 4 == 0 { "keep" } else { "skip" };
        // Cross-project ties on updated_at.
        let updated_at = 1_000 + ((id * 13) % 240);
        values.push(format!(
            "({id}, '{project}', {updated_at}, '{kind}', 'body-{id}')"
        ));
    }
    for chunk in values.chunks(400) {
        run(
            &runtime,
            &format!(
                "INSERT INTO threads (id, project_id, updated_at, kind, payload) VALUES {}",
                chunk.join(", ")
            ),
        );
    }
    let check_all = |rt: &RedDBRuntime, label: &str| {
        let cases = [
            "SELECT id, updated_at AS at, payload FROM threads WHERE project_id IN ('p-a', 'p-b', 'p-c') ORDER BY updated_at DESC LIMIT 20",
            "SELECT id, updated_at AS at, payload FROM threads WHERE project_id IN ('p-a', 'p-b', 'p-c') ORDER BY updated_at DESC LIMIT 15 OFFSET 8",
            "SELECT id, updated_at AS at, payload FROM threads WHERE project_id IN ('p-a', 'p-b', 'p-c') ORDER BY updated_at ASC LIMIT 20 OFFSET 5",
            "SELECT id, updated_at AS at, payload FROM threads WHERE project_id IN ('p-a', 'p-b', 'p-c') AND updated_at < 1200 ORDER BY updated_at DESC LIMIT 12",
            "SELECT id, updated_at AS at, payload FROM threads WHERE project_id IN ('p-a', 'p-b', 'p-c') AND kind = 'keep' ORDER BY updated_at DESC LIMIT 8",
            "SELECT id, updated_at AS at, payload FROM threads WHERE (project_id = 'p-a' OR project_id = 'p-b') ORDER BY updated_at DESC LIMIT 12",
            "SELECT id, updated_at AS at, payload FROM threads WHERE project_id IN ('p-a', 'p-b', 'p-c') ORDER BY updated_at DESC, id ASC LIMIT 16 OFFSET 3",
        ];
        for sql in cases {
            let before = READS.with(Cell::get);
            let actual = rows(rt, sql);
            let used = READS.with(Cell::get) != before;
            OFF.with(|off| off.set(true));
            let expected = rows(rt, &sql.replace("SELECT id,", "SELECT  id,"));
            OFF.with(|off| off.set(false));
            assert_eq!(actual, expected, "{label}: {sql}");
            assert!(used, "{label}: expected multi-prefix OrderedEnd for {sql}");
        }
    };
    check_all(&runtime, "in-memory");
    runtime.flush().expect("checkpoint threads");
    check_all(&runtime, "checkpointed");

    // Uncheckpointed inserts, updates across projects, and deletes.
    run(
        &runtime,
        "INSERT INTO threads (id, project_id, updated_at, kind, payload) VALUES \
         (9001, 'p-b', 2500, 'keep', 'hot-b'), \
         (9002, 'p-a', 2500, 'keep', 'hot-a-tie'), \
         (9003, 'p-c', 2499, 'skip', 'hot-c')",
    );
    run(
        &runtime,
        "UPDATE threads SET project_id = 'p-a', updated_at = 2498, kind = 'keep' WHERE id = 4",
    );
    run(&runtime, "UPDATE threads SET updated_at = 500 WHERE id = 6");
    run(&runtime, "DELETE FROM threads WHERE id = 12");
    check_all(&runtime, "overlay-mutated");

    runtime.flush().expect("checkpoint mutated");
    drop(runtime);
    runtime = open(&directory);
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    check_all(&runtime, "reopened");

    // NULLS LAST works when NULLs exist under one of the IN prefixes; NULLS FIRST falls back cleanly.
    run(
        &runtime,
        "INSERT INTO threads (id, project_id, updated_at, kind, payload) VALUES \
         (9100, 'p-a', NULL, 'keep', 'null-a'), \
         (9101, 'p-c', NULL, 'keep', 'null-c')",
    );
    let nulls_last_sql = "SELECT id, updated_at AS at, payload FROM threads \
                          WHERE project_id IN ('p-a', 'p-b', 'p-c') \
                          ORDER BY updated_at DESC NULLS LAST LIMIT 15";
    let before = READS.with(Cell::get);
    let actual_nl = rows(&runtime, nulls_last_sql);
    let used_nl = READS.with(Cell::get) != before;
    OFF.with(|off| off.set(true));
    let expected_nl = rows(
        &runtime,
        &nulls_last_sql.replace("SELECT id,", "SELECT  id,"),
    );
    OFF.with(|off| off.set(false));
    assert_eq!(actual_nl, expected_nl, "NULLS LAST parity");
    assert!(used_nl, "expected OrderedEnd for multi-prefix NULLS LAST");

    let nulls_first_sql = "SELECT id, updated_at AS at, payload FROM threads \
                           WHERE project_id IN ('p-a', 'p-b', 'p-c') \
                           ORDER BY updated_at DESC NULLS FIRST LIMIT 15";
    let actual_nf = rows(&runtime, nulls_first_sql);
    OFF.with(|off| off.set(true));
    let expected_nf = rows(
        &runtime,
        &nulls_first_sql.replace("SELECT id,", "SELECT  id,"),
    );
    OFF.with(|off| off.set(false));
    assert_eq!(actual_nf, expected_nf, "NULLS FIRST parity");
    assert_eq!(actual_nf[0].1, Some(Value::Null));

    // > 64 IN values falls back cleanly and matches ground truth.
    let over_64 = (0..65)
        .map(|i| format!("'p-{i}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let over_64_sql = format!(
        "SELECT id, updated_at AS at, payload FROM threads \
         WHERE project_id IN ('p-a', {over_64}) ORDER BY updated_at DESC LIMIT 10"
    );
    let before = READS.with(Cell::get);
    let actual_over = rows(&runtime, &over_64_sql);
    let used_over = READS.with(Cell::get) != before;
    OFF.with(|off| off.set(true));
    let expected_over = rows(&runtime, &over_64_sql.replace("SELECT id,", "SELECT  id,"));
    OFF.with(|off| off.set(false));
    assert!(!used_over, "expected > 64 IN prefixes to fall back");
    assert_eq!(actual_over, expected_over, "> 64 IN fallback parity");
}
