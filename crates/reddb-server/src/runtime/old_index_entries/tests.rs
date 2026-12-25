use super::{OldIndexCheck, Progress};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use reddb_types::Value;

std::thread_local! {
    static WRITE_OLD_TREES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(in crate::runtime) fn write_old_trees() -> bool {
    WRITE_OLD_TREES.with(std::cell::Cell::get)
}

/// Runs `work` as a server that gives a row without a column no entry.
pub(in crate::runtime) fn before_the_change<T>(work: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            WRITE_OLD_TREES.with(|old| old.set(false));
        }
    }
    WRITE_OLD_TREES.with(|old| old.set(true));
    let _reset = Reset;
    work()
}

struct Store {
    _directory: tempfile::TempDir,
    options: RedDBOptions,
}

impl Store {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("rows.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        Self {
            _directory: directory,
            options,
        }
    }

    fn open(&self) -> RedDBRuntime {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(self.options.clone())
        })
        .expect("open")
    }
}

fn run(runtime: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
    runtime.invalidate_result_cache();
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The rows of `sql`, which begins with `SELECT id` or `SELECT COUNT(*) AS id`.
fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = run(runtime, sql)
        .result
        .records
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            Some(Value::UnsignedInteger(id)) => *id as i64,
            other => panic!("{sql}: {other:?}"),
        })
        .collect();
    if !sql.contains("ORDER BY") {
        ids.sort_unstable();
    }
    ids
}

/// How many rows the B-trees name, `None` if they leave it to the table.
fn found(runtime: &RedDBRuntime, table: &str, filter: &Filter) -> Option<usize> {
    runtime
        .index_store_ref()
        .paged_btree_lookup(table, filter)
        .expect("lookup")
        .map(|ids| ids.len())
}

fn is_null(table: &str, column: &str) -> Filter {
    Filter::IsNull(FieldRef::column(table, column))
}

fn compare(table: &str, column: &str, op: CompareOp, value: i64) -> Filter {
    Filter::Compare {
        field: FieldRef::column(table, column),
        op,
        value: Value::Integer(value),
    }
}

/// The tree on disk has exactly the entries that the rows on disk ask for.
fn assert_tree(runtime: &RedDBRuntime, table: &str, index: &str) {
    let finding = runtime
        .db()
        .store()
        .verify_persisted_secondary_index(table, index, 1024 * 1024)
        .expect("read");
    assert_eq!(finding, None, "{table}.{index}");
}

fn root_page(runtime: &RedDBRuntime, table: &str, index: &str) -> u32 {
    let store = runtime.db().store();
    store
        .secondary_index_root(table, index)
        .expect("published tree")
}

fn provider(
    runtime: &RedDBRuntime,
    table: &str,
    index: &str,
) -> std::sync::Arc<super::RuntimeBtreeIndex> {
    let key = (table.to_string(), index.to_string());
    let providers = runtime.index_store_ref().paged_btrees.read();
    std::sync::Arc::clone(providers.get(&key).expect("paged index"))
}

fn is_old(runtime: &RedDBRuntime, table: &str, index: &str) -> bool {
    provider(runtime, table, index).old_entries.read().is_some()
}

fn check_old_indexes(runtime: &RedDBRuntime) {
    let mut check = OldIndexCheck::new(runtime);
    for _ in 0..1000 {
        match check.step(runtime) {
            Progress::More => {}
            Progress::SaveRuns => panic!("no save runs"),
            Progress::Finished => return,
        }
    }
    panic!("the check does not end");
}

const INDEXES: [(&str, &str); 6] = [
    ("on_n", "(n)"),
    ("on_a_n", "(a, n)"),
    ("on_n_a", "(n, a)"),
    ("on_b_n_a", "(b, n, a)"),
    ("on_n_m", "(n, m)"),
    ("late", "(a, n)"),
];

const QUESTIONS: [&str; 19] = [
    "SELECT id FROM t WHERE n IS NULL",
    "SELECT id FROM t WHERE n IS NOT NULL",
    "SELECT id FROM t WHERE a = 1",
    "SELECT id FROM t WHERE a >= 1",
    "SELECT id FROM t WHERE a = 1 AND n IS NULL",
    "SELECT id FROM t WHERE a = 1 AND n IS NOT NULL",
    "SELECT id FROM t WHERE b = 'k'",
    "SELECT id FROM t WHERE b = 'k' AND n IS NULL AND a = 1",
    "SELECT id FROM t WHERE n = 5",
    "SELECT id FROM t WHERE n < 9",
    "SELECT id FROM t WHERE n <= 9 AND a = 1",
    "SELECT id FROM t WHERE n > 0",
    "SELECT id FROM t WHERE n IN (5, 9)",
    "SELECT id FROM t WHERE m IS NULL AND n IS NULL",
    "SELECT id FROM t ORDER BY n, id",
    "SELECT id FROM t WHERE a = 1 ORDER BY n DESC, id LIMIT 100",
    "SELECT COUNT(*) AS id FROM t WHERE n IS NULL",
    "SELECT COUNT(*) AS id FROM t WHERE a = 1",
    "SELECT COUNT(n) AS id FROM t",
];

/// Fills `table`: rows 1 and 8 have an `n`. `NULL` is written in rows 3, 6 and
/// 7, and rows 2, 4 and 5 leave the column out.
fn fill(runtime: &RedDBRuntime, table: &str) {
    for values in [
        "(id, a, b, n) VALUES (1, 1, 'k', 5)",
        "(id, a, b) VALUES (2, 1, 'k')",
        "(id, a, b, n) VALUES (3, 1, 'k', NULL)",
        "(id, a, b) VALUES (4, 1, 'k'), (5, 1, 'k')",
        "(id, a, b, n) VALUES (6, 1, 'k', NULL), (7, 1, 'k', NULL)",
        "(id, a, b, n) VALUES (8, 1, 'k', 9)",
    ] {
        run(runtime, &format!("INSERT INTO {table} {values}"));
    }
}

fn create(runtime: &RedDBRuntime, table: &str) {
    run(
        runtime,
        &format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, a INT, b TEXT, n INT, m INT)"),
    );
}

fn same_answers(runtime: &RedDBRuntime, when: &str) {
    for question in QUESTIONS {
        let of = |table: &str| {
            let sql = question.replace("FROM t", &format!("FROM {table}"));
            ids(runtime, &sql)
        };
        let right = of("plain");
        for (table, columns) in INDEXES {
            assert_eq!(of(table), right, "{when}: {question}, index {columns}");
        }
    }
}

fn filled(runtime: &RedDBRuntime) {
    create(runtime, "plain");
    fill(runtime, "plain");
    for (table, columns) in INDEXES {
        create(runtime, table);
        let index = format!("CREATE INDEX {table}_i ON {table} {columns} USING BTREE");
        if table != "late" {
            run(runtime, &index);
        }
        fill(runtime, table);
        if table == "late" {
            run(runtime, &index);
        }
    }
}

#[test]
fn an_index_finds_the_rows_that_lack_its_column() {
    let store = Store::new();
    let runtime = store.open();
    filled(&runtime);
    assert_eq!(
        ids(&runtime, "SELECT id FROM plain WHERE n IS NULL"),
        [2, 3, 4, 5, 6, 7]
    );
    let from_the_index = |runtime: &RedDBRuntime, when: &str| {
        assert_eq!(
            found(runtime, "on_n", &is_null("on_n", "n")),
            Some(6),
            "{when}"
        );
        let a = compare("on_a_n", "a", CompareOp::Eq, 1);
        assert_eq!(found(runtime, "on_a_n", &a), Some(8), "{when}");
        // The rows without a value don't keep a comparison from the index.
        let n = compare("on_n", "n", CompareOp::Lt, 9);
        assert_eq!(found(runtime, "on_n", &n), Some(1), "{when}");
    };
    same_answers(&runtime, "in memory");
    from_the_index(&runtime, "in memory");
    runtime.checkpoint().expect("save");
    same_answers(&runtime, "saved");
    from_the_index(&runtime, "saved");
    drop(runtime);
    let runtime = store.open();
    same_answers(&runtime, "after a restart");
    from_the_index(&runtime, "after a restart");
    for (table, _) in INDEXES {
        assert!(!is_old(&runtime, table, &format!("{table}_i")));
        assert_tree(&runtime, table, &format!("{table}_i"));
    }
}

#[test]
fn update_and_delete_reach_the_rows_that_lack_the_column() {
    for saved in [false, true] {
        for change in [
            "UPDATE t SET b = 'done' WHERE n IS NULL",
            "UPDATE t SET b = 'done' WHERE a = 1 AND n IS NULL",
            "UPDATE t SET n = 1 WHERE n IS NULL",
            "UPDATE t SET a = 2 WHERE a = 1",
            "DELETE FROM t WHERE n IS NULL",
            "DELETE FROM t WHERE a = 1 AND n IS NULL",
        ] {
            let store = Store::new();
            let runtime = store.open();
            filled(&runtime);
            if saved {
                runtime.checkpoint().expect("save");
            }
            let changed: Vec<_> = std::iter::once("plain")
                .chain(INDEXES.map(|(table, _)| table))
                .map(|table| {
                    let sql = change
                        .replace("UPDATE t", &format!("UPDATE {table}"))
                        .replace("FROM t", &format!("FROM {table}"));
                    run(&runtime, &sql).affected_rows
                })
                .collect();
            let right = if change.ends_with("a = 1") { 8 } else { 6 };
            assert!(
                changed.iter().all(|rows| *rows == right),
                "{change}, saved: {saved}: {changed:?}"
            );
            same_answers(&runtime, change);
            runtime.checkpoint().expect("save");
            same_answers(&runtime, change);
            for (table, _) in INDEXES {
                assert_tree(&runtime, table, &format!("{table}_i"));
            }
        }
    }
}

#[test]
fn a_row_without_any_indexed_column_keeps_one_entry() {
    let store = Store::new();
    let runtime = store.open();
    run(
        &runtime,
        "CREATE TABLE t (id BIGINT, a INT, n INT, m INT, note TEXT)",
    );
    run(&runtime, "CREATE INDEX t_n ON t (n) USING BTREE");
    run(&runtime, "CREATE INDEX t_n_m ON t (n, m) USING BTREE");
    run(&runtime, "INSERT INTO t (id, note) VALUES (1, 'a')");
    run(
        &runtime,
        "INSERT INTO t (id, note) VALUES (2, 'a'), (3, 'a')",
    );
    let nulls = is_null("t", "n");
    for round in 0..3 {
        // A column without an index, then one of two indexed ones.
        run(&runtime, "UPDATE t SET note = 'b' WHERE id = 1");
        run(&runtime, "UPDATE t SET note = 'c'");
        run(&runtime, "UPDATE t SET m = 7 WHERE id = 2");
        assert_eq!(found(&runtime, "t", &nulls), Some(3), "round {round}");
        let both = Filter::And(
            Box::new(nulls.clone()),
            Box::new(compare("t", "m", CompareOp::Eq, 7)),
        );
        assert_eq!(found(&runtime, "t", &both), Some(1), "round {round}");
        assert_eq!(ids(&runtime, "SELECT id FROM t WHERE n IS NULL"), [1, 2, 3]);
        runtime.checkpoint().expect("save");
        assert_tree(&runtime, "t", "t_n");
        assert_tree(&runtime, "t", "t_n_m");
    }
    run(&runtime, "BEGIN");
    run(&runtime, "UPDATE t SET note = 'd', n = 4 WHERE id = 3");
    run(&runtime, "ROLLBACK");
    assert_eq!(ids(&runtime, "SELECT id FROM t WHERE n IS NULL"), [1, 2, 3]);
    run(&runtime, "DELETE FROM t WHERE id = 1");
    assert_eq!(ids(&runtime, "SELECT id FROM t WHERE n IS NULL"), [2, 3]);
    runtime.checkpoint().expect("save");
    assert_tree(&runtime, "t", "t_n");
    drop(runtime);
    let runtime = store.open();
    assert_eq!(ids(&runtime, "SELECT id FROM t WHERE n IS NULL"), [2, 3]);
}

#[test]
fn a_column_added_later_is_found_as_missing() {
    let store = Store::new();
    let runtime = store.open();
    run(&runtime, "CREATE TABLE t (id BIGINT, a INT)");
    run(&runtime, "CREATE INDEX t_a ON t (a) USING BTREE");
    run(&runtime, "INSERT INTO t (id, a) VALUES (1, 1), (2, 1)");
    runtime.checkpoint().expect("save");
    run(&runtime, "ALTER TABLE t ADD COLUMN n INT");
    run(&runtime, "CREATE INDEX t_n ON t (n) USING BTREE");
    run(&runtime, "CREATE INDEX t_a_n ON t (a, n) USING BTREE");
    run(&runtime, "INSERT INTO t (id, a, n) VALUES (3, 1, 5)");
    let check = |runtime: &RedDBRuntime| {
        assert_eq!(ids(runtime, "SELECT id FROM t WHERE n IS NULL"), [1, 2]);
        assert_eq!(ids(runtime, "SELECT id FROM t WHERE a = 1"), [1, 2, 3]);
        assert_eq!(ids(runtime, "SELECT id FROM t WHERE n = 5"), [3]);
    };
    check(&runtime);
    runtime.checkpoint().expect("save");
    check(&runtime);
    drop(runtime);
    check(&store.open());
}

/// `gaps` has rows without `n`, `whole` has none.
fn old_store() -> Store {
    let store = Store::new();
    before_the_change(|| {
        let runtime = store.open();
        filled(&runtime);
        for table in ["gaps", "whole"] {
            run(
                &runtime,
                &format!("CREATE TABLE {table} (id BIGINT NOT NULL, a INT, n INT)"),
            );
            for (name, columns) in [("n", "(n)"), ("a_n", "(a, n)"), ("id", "(id)")] {
                run(
                    &runtime,
                    &format!("CREATE INDEX {table}_{name} ON {table} {columns} USING BTREE"),
                );
            }
            run(
                &runtime,
                &format!("INSERT INTO {table} (id, a, n) VALUES (1, 1, 5), (2, 1, NULL)"),
            );
        }
        run(&runtime, "INSERT INTO gaps (id, a) VALUES (3, 1)");
        runtime.checkpoint().expect("save");
    });
    store
}

#[test]
fn an_older_tree_answers_what_it_can_and_counts_as_complete_after_a_check() {
    let store = old_store();
    let runtime = store.open();
    let one = |table: &str| compare(table, "n", CompareOp::Eq, 5);
    let prefix = |table: &str| compare(table, "a", CompareOp::Eq, 1);
    same_answers(&runtime, "older trees");
    for table in ["gaps", "whole"] {
        assert!(is_old(&runtime, table, &format!("{table}_n")));
        assert!(is_old(&runtime, table, &format!("{table}_id")));
        let id = Filter::Compare {
            field: FieldRef::column(table, "id"),
            op: CompareOp::Eq,
            value: Value::BigInt(1),
        };
        assert_eq!(found(&runtime, table, &id), Some(1), "{table}");
        assert_eq!(found(&runtime, table, &one(table)), Some(1), "{table}");
        assert_eq!(found(&runtime, table, &is_null(table, "n")), None);
        assert_eq!(found(&runtime, table, &prefix(table)), None);
    }
    let root = root_page(&runtime, "whole", "whole_a_n");

    check_old_indexes(&runtime);
    assert!(is_old(&runtime, "gaps", "gaps_n"));
    assert!(!is_old(&runtime, "gaps", "gaps_id"));
    assert!(!is_old(&runtime, "whole", "whole_n"));
    assert_eq!(found(&runtime, "gaps", &prefix("gaps")), None);
    assert_eq!(found(&runtime, "whole", &prefix("whole")), Some(2));
    assert_eq!(found(&runtime, "whole", &is_null("whole", "n")), Some(1));
    same_answers(&runtime, "checked");
    // Not built again.
    assert_eq!(root_page(&runtime, "whole", "whole_a_n"), root);

    // Rows without the column, now also in the table that had none.
    for table in ["gaps", "whole"] {
        run(
            &runtime,
            &format!("INSERT INTO {table} (id, a) VALUES (9, 1)"),
        );
    }
    let check = |runtime: &RedDBRuntime, when: &str| {
        for (table, nulls) in [("gaps", vec![2, 3, 9]), ("whole", vec![2, 9])] {
            let sql = format!("SELECT id FROM {table} WHERE n IS NULL");
            assert_eq!(ids(runtime, &sql), nulls, "{when}");
            let sql = format!("SELECT id FROM {table} WHERE a = 1");
            assert_eq!(ids(runtime, &sql).len(), nulls.len() + 1, "{when}");
            assert_tree(runtime, table, &format!("{table}_a_n"));
        }
        assert_eq!(found(runtime, "whole", &prefix("whole")), Some(3), "{when}");
    };
    runtime.checkpoint().expect("save");
    check(&runtime, "saved");
    drop(runtime);
    let runtime = store.open();
    assert!(!is_old(&runtime, "whole", "whole_n"));
    assert!(is_old(&runtime, "gaps", "gaps_n"));
    check(&runtime, "after a restart");
    same_answers(&runtime, "after a restart");
}

/// Older versions did not look at the rows that are there before `SET NOT NULL`.
#[test]
fn an_older_tree_over_not_null_columns_is_checked_too() {
    let store = Store::new();
    before_the_change(|| {
        let runtime = store.open();
        for (table, row) in [
            ("gaps", "(id, a) VALUES (2, 1)"),
            ("whole", "(id, a, n) VALUES (2, 1, 6)"),
        ] {
            run(
                &runtime,
                &format!("CREATE TABLE {table} (id BIGINT, a INT, n INT)"),
            );
            run(
                &runtime,
                &format!("INSERT INTO {table} (id, a, n) VALUES (1, 1, 5)"),
            );
            run(&runtime, &format!("INSERT INTO {table} {row}"));
            for column in ["a", "n"] {
                run(
                    &runtime,
                    &format!("ALTER TABLE {table} ALTER COLUMN {column} SET NOT NULL"),
                );
            }
            run(
                &runtime,
                &format!("CREATE INDEX {table}_i ON {table} (a, n) USING BTREE"),
            );
        }
        runtime.checkpoint().expect("save");
    });
    let runtime = store.open();
    let prefix = |table: &str| compare(table, "a", CompareOp::Eq, 1);
    // Before the check the columns are taken as they are declared.
    assert_eq!(found(&runtime, "whole", &prefix("whole")), Some(2));
    check_old_indexes(&runtime);
    let check = |runtime: &RedDBRuntime, when: &str| {
        for table in ["gaps", "whole"] {
            let sql = format!("SELECT id FROM {table} WHERE a = 1");
            assert_eq!(ids(runtime, &sql), [1, 2], "{table}, {when}");
        }
        assert_eq!(
            ids(runtime, "SELECT id FROM gaps WHERE n IS NULL"),
            [2],
            "{when}"
        );
        assert!(is_old(runtime, "gaps", "gaps_i"), "{when}");
        assert!(!is_old(runtime, "whole", "whole_i"), "{when}");
        assert_eq!(found(runtime, "whole", &prefix("whole")), Some(2), "{when}");
    };
    check(&runtime, "checked");
    runtime.checkpoint().expect("save");
    drop(runtime);
    let runtime = store.open();
    check_old_indexes(&runtime);
    check(&runtime, "after a restart");
    // Made again, the index has the row.
    run(&runtime, "DROP INDEX gaps_i ON gaps");
    run(&runtime, "CREATE INDEX gaps_i ON gaps (a, n) USING BTREE");
    assert!(!is_old(&runtime, "gaps", "gaps_i"));
    assert_eq!(found(&runtime, "gaps", &prefix("gaps")), Some(2));
}

/// A server from before the change does not know the tree that counts as
/// complete: it builds its own, and the next newer one checks that again.
#[test]
fn a_tree_that_an_older_server_made_after_the_check_is_checked_again() {
    let store = old_store();
    let runtime = store.open();
    check_old_indexes(&runtime);
    assert!(!is_old(&runtime, "whole", "whole_n"));
    runtime.checkpoint().expect("save");
    drop(runtime);
    before_the_change(|| {
        let runtime = store.open();
        run(&runtime, "INSERT INTO whole (id, a) VALUES (9, 1)");
        runtime.checkpoint().expect("save");
    });
    let runtime = store.open();
    let check = |when: &str| {
        assert!(is_old(&runtime, "whole", "whole_n"), "{when}");
        for (condition, right) in [("n IS NULL", vec![2, 9]), ("a = 1", vec![1, 2, 9])] {
            let sql = format!("SELECT id FROM whole WHERE {condition}");
            assert_eq!(ids(&runtime, &sql), right, "{when}: {condition}");
        }
    };
    check("before the check");
    check_old_indexes(&runtime);
    check("after the check");
}

#[test]
fn a_change_of_an_older_tree_is_saved_without_a_new_one() {
    let store = old_store();
    let runtime = store.open();
    let builds = |runtime: &RedDBRuntime| {
        run(runtime, "UPDATE gaps SET n = 6 WHERE id = 1");
        run(runtime, "UPDATE gaps SET a = 1 WHERE id = 3");
        run(runtime, "DELETE FROM gaps WHERE id = 2");
        runtime.checkpoint().expect("save");
        assert_eq!(ids(runtime, "SELECT id FROM gaps WHERE n = 6"), [1]);
        assert_eq!(ids(runtime, "SELECT id FROM gaps WHERE n IS NULL"), [3]);
        assert_tree(runtime, "gaps", "gaps_n");
        assert_tree(runtime, "gaps", "gaps_a_n");
    };
    builds(&runtime);
    assert!(is_old(&runtime, "gaps", "gaps_n"));
    // Made again, the index has an entry for every row.
    run(&runtime, "DROP INDEX gaps_n ON gaps");
    run(&runtime, "CREATE INDEX gaps_n ON gaps (n) USING BTREE");
    assert!(!is_old(&runtime, "gaps", "gaps_n"));
    assert_eq!(found(&runtime, "gaps", &is_null("gaps", "n")), Some(1));
    runtime.checkpoint().expect("save");
    drop(runtime);
    let runtime = store.open();
    assert!(!is_old(&runtime, "gaps", "gaps_n"));
    assert_eq!(found(&runtime, "gaps", &is_null("gaps", "n")), Some(1));
}

#[test]
fn a_row_saved_during_the_check_is_noticed() {
    let store = old_store();
    let runtime = store.open();
    let mut check = OldIndexCheck::new(&runtime);
    check
        .collections
        .retain(|indexes| indexes[0].collection == "whole");
    {
        // A save that copies trees began before the check was done.
        let _copies = runtime.index_store_ref().tree_copies.read();
        assert!(matches!(check.step(&runtime), Progress::SaveRuns));
        run(&runtime, "INSERT INTO whole (id, a) VALUES (9, 1)");
        runtime.checkpoint().expect("save");
    }
    while !matches!(check.step(&runtime), Progress::Finished) {}
    assert!(is_old(&runtime, "whole", "whole_n"));
    assert_eq!(
        ids(&runtime, "SELECT id FROM whole WHERE n IS NULL"),
        [2, 9]
    );
    assert_eq!(ids(&runtime, "SELECT id FROM whole WHERE a = 1"), [1, 2, 9]);
}

#[test]
fn a_kill_after_the_check_leaves_right_answers() {
    let store = old_store();
    let runtime = store.open();
    check_old_indexes(&runtime);
    run(&runtime, "INSERT INTO whole (id, a) VALUES (9, 1)");
    // Without a save: the next start reads what the disk has.
    let copy = tempfile::tempdir().expect("copy");
    let from = store.options.data_path.clone().expect("path");
    let folder = from.parent().expect("folder");
    for entry in std::fs::read_dir(folder).expect("folder") {
        let entry = entry.expect("entry");
        if entry.file_type().expect("type").is_file() {
            std::fs::copy(entry.path(), copy.path().join(entry.file_name())).expect("copy");
        }
    }
    let mut options = store.options.clone();
    options.data_path = Some(copy.path().join("rows.rdb"));
    let killed = Store {
        _directory: copy,
        options,
    };
    let runtime = killed.open();
    assert_eq!(
        ids(&runtime, "SELECT id FROM whole WHERE n IS NULL"),
        [2, 9]
    );
    assert_eq!(ids(&runtime, "SELECT id FROM whole WHERE a = 1"), [1, 2, 9]);
    same_answers(&runtime, "after a kill");
}

/// A point keeps its metric, time, value and tags outside of its other fields.
#[test]
fn an_index_of_a_time_series_changes_no_answer() {
    const COLUMNS: [&str; 10] = [
        "metric",
        "value",
        "timestamp",
        "timestamp_ns",
        "tags",
        "tags.host",
        "region",
        "event_name",
        "payload",
        "region, tags.host",
    ];
    const CONDITIONS: [&str; 17] = [
        "metric = 'cpu'",
        "metric IS NULL",
        "value = 1.5",
        "value > 2",
        "timestamp = 200",
        "timestamp_ns > 150",
        "tags.host = 'a'",
        "tags.host IN ('a', 'c')",
        "tags.host > 'a'",
        "tags.host IS NULL",
        "tags.host IS NOT NULL",
        "region = 'eu'",
        "region IS NULL",
        "region = 'eu' AND tags.host = 'a'",
        "event_name = 'buy'",
        "event_name IS NULL",
        "payload IS NULL",
    ];
    let first = [
        "(metric, value, tags, timestamp, id, region) VALUES ('cpu', 1.5, {host: 'a'}, 100, 1, 'eu')",
        "(metric, value, tags, timestamp, id) VALUES ('cpu', 2.5, {host: 'b'}, 200, 2)",
        "(metric, value, timestamp, id, region) VALUES ('ram', 3.5, 300, 3, 'us')",
    ];
    let second = [
        "(metric, value, tags, timestamp, id, region) VALUES ('ram', 1.5, {host: 'a'}, 400, 4, 'eu')",
        "(metric, value, tags, timestamp, id) VALUES ('cpu', 4.5, {host: 'c'}, 500, 5)",
        "(event_name, payload, id) VALUES ('buy', '{\"n\": 1}', 6)",
    ];
    let answer = |runtime: &RedDBRuntime, series: &str, condition: &str| {
        runtime.invalidate_result_cache();
        let sql = format!("SELECT id FROM {series} WHERE {condition}");
        let answer = runtime.execute_query(&sql);
        answer.map_err(|error| error.to_string()).map(|answer| {
            let rows = answer.result.records.iter();
            let mut ids: Vec<_> = rows.map(|row| format!("{:?}", row.get("id"))).collect();
            ids.sort();
            ids
        })
    };
    let mut wrong = Vec::new();
    for place in ["memory", "a file, all rows in memory", "a file"] {
        let on_disk = place != "memory";
        let mut store = Store::new();
        store.options = store.options.with_bounded_disk_residency(false);
        let open = |store: &Store| match place {
            "memory" => RedDBRuntime::in_memory().expect("runtime"),
            "a file" => store.open(),
            _ => RedDBRuntime::with_options(store.options.clone()).expect("open"),
        };
        let mut runtime = open(&store);
        run(&runtime, "CREATE TIMESERIES plain");
        let mut indexed = Vec::new();
        for method in ["BTREE", "HASH", "BITMAP"] {
            for column in COLUMNS {
                let series = format!("s{}", indexed.len());
                run(&runtime, &format!("CREATE TIMESERIES {series}"));
                indexed.push((series, format!("({column}) USING {method}")));
            }
        }
        for (step, rows) in [&first[..], &second[..]].into_iter().enumerate() {
            for row in rows {
                let accepted = runtime.execute_query(&format!("INSERT INTO plain {row}"));
                for (series, index) in &indexed {
                    let same = runtime.execute_query(&format!("INSERT INTO {series} {row}"));
                    if same.is_ok() != accepted.is_ok() {
                        wrong.push(format!("{index}: {row}: accepted {}", same.is_ok()));
                    }
                }
                if let Err(error) = accepted {
                    println!("{row}: {error}");
                }
            }
            if step == 0 {
                for (series, index) in &indexed {
                    let sql = format!("CREATE INDEX i_{series} ON {series} {index}");
                    if let Err(error) = runtime.execute_query(&sql) {
                        println!("{sql}: {error}");
                    }
                }
            }
        }
        for when in ["new", "saved", "after a restart"] {
            if on_disk && when == "saved" {
                runtime.checkpoint().expect("save");
            }
            if on_disk && when == "after a restart" {
                drop(runtime);
                runtime = open(&store);
                check_old_indexes(&runtime);
            }
            for condition in CONDITIONS {
                let right = answer(&runtime, "plain", condition);
                println!("{place}, {when}, {condition}: {right:?}");
                for (series, index) in &indexed {
                    let found = answer(&runtime, series, condition);
                    if found != right {
                        wrong.push(format!(
                            "{place}, {when}, {index}, {condition}: {found:?}, not {right:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
