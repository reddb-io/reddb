//! `SUM` and `COUNT` from the saved columns of a table, while rows are removed
//! and while older readers are open.
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const ROWS: i64 = 6_145; // three full groups of 2,048 rows and one row

fn open(path: &std::path::Path) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap();
    run(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    rt
}

fn run(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn insert(rt: &RedDBRuntime, rows: &[(i64, i64)]) {
    for part in rows.chunks(500) {
        let values: Vec<_> = part
            .iter()
            .map(|(id, amount)| format!("({id},{id},{amount},'a note')"))
            .collect();
        run(
            rt,
            &format!(
                "INSERT INTO sales (id,day,amount,note) VALUES {}",
                values.join(",")
            ),
        );
    }
}

fn seeded(path: &std::path::Path) -> (RedDBRuntime, BTreeMap<i64, i64>) {
    let rt = open(path);
    run(
        &rt,
        "CREATE TABLE sales (id BIGINT PRIMARY KEY, day INTEGER, amount BIGINT, note TEXT)",
    );
    let rows: Vec<_> = (0..ROWS).map(|id| (id, id * 7919 % 1_009)).collect();
    insert(&rt, &rows);
    rt.checkpoint().unwrap();
    (rt, rows.into_iter().collect())
}

fn number(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        None | Some(Value::Null) => 0,
        other => panic!("not a number: {other:?}"),
    }
}

/// COUNT and SUM of the rows that `condition` selects.
fn totals(rt: &RedDBRuntime, condition: &str) -> (i64, i64) {
    let sql = format!("SELECT COUNT(*) AS n, SUM(amount) AS s FROM sales{condition}");
    let result = rt
        .execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result;
    let row = &result.records[0];
    (number(row.get("n")), number(row.get("s")))
}

fn expected(rows: &BTreeMap<i64, i64>, low: i64, high: i64) -> (i64, i64) {
    rows.range(low..high)
        .fold((0, 0), |(n, s), (_, amount)| (n + 1, s + amount))
}

fn plan(rt: &RedDBRuntime, condition: &str) -> String {
    plan_and_reason(rt, condition).0
}

fn plan_and_reason(rt: &RedDBRuntime, condition: &str) -> (String, String) {
    let sql = format!("EXPLAIN ANALYZE SELECT COUNT(*) AS n, SUM(amount) AS s FROM sales{condition}");
    let result = rt.execute_query(&sql).unwrap().result;
    let text = |name: &str| match result.records[0].get(name) {
        Some(Value::Text(text)) => text.to_string(),
        other => panic!("no {name}: {other:?}"),
    };
    (text("table_scan"), text("fallback_reason"))
}

/// Which single change keeps the saved columns away, and for how long?
#[test]
fn saved_columns_come_back_after_each_kind_of_change() {
    let mut missing = Vec::new();
    for (name, changes) in [
        ("insert", vec!["INSERT INTO sales (id,day,amount,note) VALUES (9000,9000,1,'new')"]),
        ("update", vec!["UPDATE sales SET amount = 1 WHERE id = 10"]),
        ("delete", vec!["DELETE FROM sales WHERE id = 10"]),
        ("delete last", vec!["DELETE FROM sales WHERE id = 6144"]),
        ("delete many", vec!["DELETE FROM sales WHERE id < 100"]),
        (
            "delete, insert",
            vec![
                "DELETE FROM sales WHERE id = 10",
                "INSERT INTO sales (id,day,amount,note) VALUES (9000,9000,1,'new')",
            ],
        ),
        (
            "transaction",
            vec!["BEGIN", "DELETE FROM sales WHERE id = 10", "COMMIT"],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (rt, _) = seeded(&dir.path().join("change.rdb"));
        assert_eq!(plan(&rt, ""), "columnar");
        set_current_connection_id(91_001);
        for sql in &changes {
            run(&rt, sql);
        }
        rt.checkpoint().unwrap();
        println!("{name}, only a checkpoint: {:?}", plan_and_reason(&rt, ""));
        if save_until_columnar(&rt, name).is_none() {
            missing.push(name);
        }
        clear_current_connection_id();
    }
    assert!(missing.is_empty(), "the saved columns never came back after: {missing:?}");
}

/// `VACUUM` removes whatever no reader needs; the first checkpoint saves that.
/// Prints what each step did.
fn remove_and_save(rt: &RedDBRuntime, label: &str) {
    let message = rt.execute_query("VACUUM sales").unwrap().result;
    let vacuum = message
        .records
        .first()
        .map(|row| format!("{:?}", row.get("message")))
        .unwrap_or_default();
    let mut built = Vec::new();
    for _ in 0..2 {
        let (_, work) =
            reddb_engine::storage::scan_metrics::capture(|| rt.checkpoint().unwrap());
        built.push((work.projection_rows_scanned, work.projection_rows_checked));
    }
    let (plan, reason) = plan_and_reason(rt, "");
    println!("{label}: {plan} ({reason}), rows scanned and decoded {built:?}, {vacuum}");
}

/// Repeats that until the saved columns answer. Returns the rounds it took.
fn save_until_columnar(rt: &RedDBRuntime, label: &str) -> Option<usize> {
    (1..=5).find(|round| {
        remove_and_save(rt, &format!("{label}, try {round}"));
        plan(rt, "") == "columnar"
    })
}

/// A checkpoint must keep every row that an open transaction can still read,
/// whether the DELETE began before that transaction or after it.
#[test]
fn an_older_reader_keeps_its_total_after_delete_and_checkpoint() {
    let mut unused = false;
    for delete_began_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (rt, mut rows) = seeded(&dir.path().join("reader.rdb"));
        let before = expected(&rows, 0, i64::MAX);
        assert_eq!(plan(&rt, ""), "columnar");

        const DELETE: &str = "DELETE FROM sales WHERE id < 100";
        const WRITER: u64 = 92_001;
        const READER: u64 = 92_002;
        const OTHER: u64 = 92_003;
        if delete_began_first {
            set_current_connection_id(WRITER);
            run(&rt, "BEGIN");
            run(&rt, DELETE);
        }
        set_current_connection_id(READER);
        run(&rt, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert_eq!(totals(&rt, ""), before);
        set_current_connection_id(WRITER);
        run(&rt, if delete_began_first { "COMMIT" } else { DELETE });
        rows.retain(|id, _| *id >= 100);
        let after = expected(&rows, 0, i64::MAX);

        for round in 0..3 {
            // Later writers move the numbers of finished transactions on.
            set_current_connection_id(OTHER);
            run(&rt, "UPDATE sales SET note = 'changed' WHERE id = 5000");
            remove_and_save(&rt, "older reader open");
            assert_eq!(totals(&rt, ""), after, "new reader, round {round}");
            set_current_connection_id(READER);
            assert_eq!(
                totals(&rt, ""),
                before,
                "older reader, round {round}, DELETE first: {delete_began_first}"
            );
            assert_eq!(
                totals(&rt, " WHERE day BETWEEN 0 AND 99"),
                expected(&(0..100).map(|id| (id, id * 7919 % 1_009)).collect(), 0, 100),
            );
        }
        set_current_connection_id(READER);
        run(&rt, "COMMIT");
        set_current_connection_id(OTHER);
        let tries = save_until_columnar(&rt, "older reader ended");
        assert_eq!(totals(&rt, ""), after);
        unused |= tries.is_none();
        clear_current_connection_id();
    }
    assert!(!unused, "the check never used the saved columns");
}

/// A removed row moves every later row one place forward. Groups of saved
/// columns after it must not be used again.
#[test]
fn removed_rows_never_leave_an_old_group_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups.rdb");
    let (mut rt, mut rows) = seeded(&path);
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut pick = |n: i64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as i64
    };
    let mut next = ROWS;
    let mut columnar = 0;
    for round in 0..25 {
        // The first rounds are the exact cases; the rest is random.
        let (removed, added, changed): (Vec<i64>, i64, Vec<i64>) = match round {
            0 => (vec![5], 0, vec![]),            // one group fewer
            1 => (vec![6], 1, vec![]),            // the same number of rows
            2 => (vec![2_500, 2_501], 2, vec![]), // in the second group
            3 => (vec![next - 1], 1, vec![]),     // the last row
            4 => (vec![], 0, vec![10, 4_000]),
            _ => (
                (0..pick(4)).map(|_| pick(next)).collect(),
                pick(4),
                (0..pick(3)).map(|_| pick(next)).collect(),
            ),
        };
        for id in &removed {
            run(&rt, &format!("DELETE FROM sales WHERE id = {id}"));
            rows.remove(id);
        }
        for id in &changed {
            run(&rt, &format!("UPDATE sales SET amount = amount + 1000 WHERE id = {id}"));
            if let Some(amount) = rows.get_mut(id) {
                *amount += 1_000;
            }
        }
        let new: Vec<_> = (next..next + added).map(|id| (id, 5_000 + id)).collect();
        insert(&rt, &new);
        rows.extend(new);
        next += added;
        // Also a checkpoint between the change and the removal of old rows.
        if pick(2) == 0 {
            rt.checkpoint().unwrap();
        }
        save_until_columnar(&rt, &format!("round {round}"));
        if round % 10 == 9 {
            drop(rt);
            rt = open(&path);
        }
        columnar += usize::from(plan(&rt, "") == "columnar");
        assert_eq!(totals(&rt, ""), expected(&rows, 0, i64::MAX), "round {round}");
        for (low, high) in [(0, 2_048), (2_040, 4_100), (4_096, next + 1)] {
            assert_eq!(
                totals(&rt, &format!(" WHERE day BETWEEN {low} AND {}", high - 1)),
                expected(&rows, low, high),
                "round {round}, {low} to {high}"
            );
        }
    }
    println!("{columnar} of 25 rounds used the saved columns");
    assert!(columnar >= 20, "only {columnar} rounds used the saved columns");
}

/// Lets the readers end when the writer fails, too.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Every transaction leaves the number of rows and the total as they were:
/// whatever a reader sees must add up.
#[test]
fn totals_stay_constant_beside_writers_and_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, rows) = seeded(&dir.path().join("busy.rdb"));
    let constant = expected(&rows, 0, i64::MAX);
    let stop = AtomicBool::new(false);
    let (reads, columnar, commits) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    // Reads of each reader. Rows go away once no older statement runs.
    let done: Vec<AtomicU64> = (0..3).map(|_| AtomicU64::new(0)).collect();
    std::thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        for reader in 0..3_u64 {
            let (rt, stop, reads, done) = (&rt, &stop, &reads, &done[reader as usize]);
            scope.spawn(move || {
                set_current_connection_id(93_100 + reader);
                while !stop.load(Ordering::Relaxed) {
                    assert_eq!(totals(rt, ""), constant);
                    done.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(totals(rt, " WHERE day BETWEEN 0 AND 100000000"), constant);
                    done.fetch_add(1, Ordering::Relaxed);
                    reads.fetch_add(2, Ordering::Relaxed);
                }
            });
        }
        let started = Instant::now();
        set_current_connection_id(93_200);
        let mut id = 0;
        let mut new = ROWS;
        while started.elapsed() < Duration::from_secs(25) && id + 4 < ROWS {
            // Pauses let a checkpoint finish without a newer change.
            for _ in 0..4 {
                let amount = rows[&id];
                run(&rt, "BEGIN");
                run(&rt, &format!("DELETE FROM sales WHERE id = {id}"));
                run(
                    &rt,
                    &format!("INSERT INTO sales (id,day,amount,note) VALUES ({new},{new},{amount},'moved')"),
                );
                run(&rt, "COMMIT");
                commits.fetch_add(1, Ordering::Relaxed);
                id += 1;
                new += 1;
            }
            let before: Vec<_> = done.iter().map(|n| n.load(Ordering::Relaxed)).collect();
            let waited = Instant::now();
            while waited.elapsed() < Duration::from_secs(5)
                && done
                    .iter()
                    .zip(&before)
                    .any(|(now, before)| now.load(Ordering::Relaxed) < before + 2)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            remove_and_save(&rt, "beside readers");
            for _ in 0..5 {
                columnar.fetch_add(u64::from(plan(&rt, "") == "columnar"), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    });
    let columnar = columnar.load(Ordering::Relaxed);
    println!(
        "{} reads, {} commits, {columnar} plans with the saved columns",
        reads.load(Ordering::Relaxed),
        commits.load(Ordering::Relaxed)
    );
    assert!(reads.load(Ordering::Relaxed) > 20 && columnar > 5);
    clear_current_connection_id();
}
