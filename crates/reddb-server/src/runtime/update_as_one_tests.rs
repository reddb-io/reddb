//! An `UPDATE` of many rows is one change (B-1102): others see all of it or
//! nothing, and an `UPDATE` that is refused leaves nothing.
use super::impl_dml_batch::{FAIL_BLOCK_AFTER, FAIL_INDEX_ENTRY};
use super::mvcc::set_current_connection_id;
use super::update_rows::FREED_ROWS;
use super::RedDBRuntime;
use crate::replication::ReplicationConfig;
use crate::RedDBOptions;
use reddb_types::Value;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

const BLOCK: i64 = super::impl_dml::UPDATE_APPLY_CHUNK_SIZE as i64;
/// More rows than three of the blocks in which they are stored.
const MANY: i64 = 3 * BLOCK + 5;
const INDEX: &str = "CREATE INDEX by_v ON t (v)";
const ADD_ONE: &str = "UPDATE t SET v = v + 1";

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    runtime
        .execute_query(sql)
        .map(|answer| answer.affected_rows)
        .map_err(|error| error.to_string())
}

/// The only column of the answer, sorted.
fn numbers(runtime: &RedDBRuntime, client: u64, sql: &str, column: &str) -> Vec<i64> {
    set_current_connection_id(client);
    let answer = runtime.execute_query(sql).expect(sql);
    let number = |value: Option<&Value>| match value {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    };
    let rows = answer.result.records.iter();
    let mut all: Vec<i64> = rows.map(|row| number(row.get(column))).collect();
    all.sort_unstable();
    all
}

fn table(options: RedDBOptions, rows: i64, more: &[&str]) -> Arc<RedDBRuntime> {
    let runtime = Arc::new(RedDBRuntime::with_options(options).expect("runtime"));
    // `one` is checked while the blocks are stored, the key before that.
    let create =
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, other INTEGER, one INTEGER UNIQUE)";
    for sql in [create].iter().chain(more) {
        on(&runtime, 1, sql).expect(sql);
    }
    for first in (0..rows).step_by(500) {
        let values: Vec<String> = (first..rows.min(first + 500))
            .map(|id| format!("({id}, 0, {id}, {id})"))
            .collect();
        let sql = format!(
            "INSERT INTO t (id, v, other, one) VALUES {}",
            values.join(", ")
        );
        on(&runtime, 1, &sql).expect("rows");
    }
    runtime
}

fn in_memory() -> RedDBOptions {
    RedDBOptions::in_memory().with_memory_budget(512 * 1024 * 1024)
}

/// The numbers of the writers whose versions are the newest ones of `name`.
fn writers(runtime: &RedDBRuntime, name: &str) -> BTreeSet<u64> {
    let rows = runtime.db().store().get_collection(name).expect(name);
    let newest = rows.query_all(|row| row.xmax == 0);
    newest.iter().map(|row| row.xmin).collect()
}

#[test]
fn all_rows_of_an_update_carry_one_number() {
    for more in [&[][..], &[INDEX][..]] {
        for rows in [2, 100, BLOCK, BLOCK + 1, MANY] {
            let case = format!("{rows} rows, {more:?}");
            let runtime = table(in_memory(), rows, more);
            let before = writers(&runtime, "t");
            assert_eq!(on(&runtime, 1, ADD_ONE), Ok(rows as u64), "{case}");
            let after = writers(&runtime, "t");
            assert_eq!(after.len(), 1, "{case}: {} numbers", after.len());
            assert!(before.is_disjoint(&after), "{case}");
            for (value, expected) in [(1, rows), (0, 0)] {
                let sql = format!("SELECT id FROM t WHERE v = {value}");
                let found = numbers(&runtime, 2, &sql, "id").len();
                assert_eq!(found as i64, expected, "{case}: {sql}");
            }
        }
    }
}

#[test]
fn all_documents_of_an_update_carry_one_number() {
    let runtime = RedDBRuntime::with_options(in_memory()).expect("runtime");
    on(&runtime, 1, "CREATE DOCUMENT d").expect("documents");
    for first in (0..MANY).step_by(500) {
        let values: Vec<String> = (first..MANY.min(first + 500))
            .map(|n| format!(r#"({{"n": {n}, "v": 0}})"#))
            .collect();
        let sql = format!("INSERT INTO d DOCUMENT VALUES {}", values.join(", "));
        on(&runtime, 1, &sql).expect("documents");
    }
    let changed = on(&runtime, 1, "UPDATE d SET v = 1");
    assert_eq!(changed, Ok(MANY as u64));
    assert_eq!(writers(&runtime, "d").len(), 1);
}

#[test]
fn a_reader_finds_an_update_whole_or_not_at_all() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("one.rdb");
    let on_disk = RedDBOptions::persistent(path).with_auto_checkpoint(0);
    for (rows, updates, options) in [
        (2, 3000, in_memory()),
        (MANY, 25, in_memory()),
        (MANY, 25, on_disk),
    ] {
        let runtime = table(options, rows, &[INDEX]);
        let done = Arc::new(AtomicBool::new(false));
        let sum_of = |runtime: &RedDBRuntime| {
            let sql = "SELECT SUM(v) AS s FROM t";
            numbers(runtime, 2, sql, "s")[0]
        };
        let reader = {
            let (runtime, done) = (Arc::clone(&runtime), Arc::clone(&done));
            std::thread::spawn(move || {
                let (mut answers, mut parts) = (0, Vec::new());
                while !done.load(Ordering::Acquire) {
                    let sum = sum_of(&runtime);
                    answers += 1;
                    if sum % rows != 0 {
                        parts.push(sum);
                    }
                }
                (answers, parts)
            })
        };
        for _ in 0..updates {
            assert_eq!(on(&runtime, 1, ADD_ONE), Ok(rows as u64));
        }
        done.store(true, Ordering::Release);
        let (answers, parts) = reader.join().expect("reader");
        let part = parts.len();
        println!("RESULT {rows} rows: {answers} answers, {part} in part");
        assert!(answers > 5, "{answers} answers prove nothing");
        assert!(parts.is_empty(), "{rows} rows: {:?}", &parts[..part.min(5)]);
        assert_eq!(sum_of(&runtime), rows * updates);
    }
}

/// All blocks but the last one are stored when the statement fails.
fn refused_in_its_last_block(is_primary: bool, events: bool) {
    let case = format!("primary: {is_primary}, events: {events}");
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("refused.rdb");
    let options = || {
        let options = RedDBOptions::persistent(&path).with_auto_checkpoint(0);
        if is_primary {
            options.with_replication(ReplicationConfig::primary())
        } else {
            options
        }
    };
    let mut more = vec![INDEX];
    more.extend(events.then_some("ALTER TABLE t ENABLE EVENTS (UPDATE) TO changes"));
    let runtime = table(options(), MANY, &more);
    FAIL_BLOCK_AFTER.set(Some((MANY / BLOCK) as usize));
    let sql = "UPDATE t SET v = v + 1, one = one + 100000";
    let refused = on(&runtime, 1, sql).expect_err("the last block fails");
    assert!(
        refused.contains("injected block failure"),
        "{case}: {refused}"
    );
    let check = |runtime: &RedDBRuntime, value: i64, step: &str| {
        for condition in [format!("v = {value}"), format!("v + 0 = {value}")] {
            let sql = format!("SELECT id FROM t WHERE {condition}");
            let found = numbers(runtime, 2, &sql, "id").len();
            assert_eq!(found as i64, MANY, "{case}, {step}: {condition}");
        }
        let all = numbers(runtime, 2, "SELECT COUNT(*) AS n FROM t", "n");
        assert_eq!(all, [MANY], "{case}, {step}");
    };
    check(&runtime, 0, "after the refusal");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options()).expect("start again");
    check(&runtime, 0, "after a start");
    assert_eq!(on(&runtime, 1, ADD_ONE), Ok(MANY as u64), "{case}");
    check(&runtime, 1, "after the next one");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options()).expect("start again");
    check(&runtime, 1, "after a second start");
}

#[test]
fn an_update_refused_in_its_last_block_leaves_nothing() {
    refused_in_its_last_block(false, false);
}

#[test]
fn an_update_refused_in_its_last_block_leaves_nothing_with_events() {
    refused_in_its_last_block(false, true);
}

#[test]
fn an_update_refused_in_its_last_block_leaves_nothing_on_a_primary() {
    refused_in_its_last_block(true, false);
}

#[test]
fn an_update_refused_in_its_last_block_leaves_nothing_on_a_primary_with_events() {
    refused_in_its_last_block(true, true);
}

/// A full disk, for example: the client reads the reason, and no row changed.
#[test]
fn an_update_that_the_log_refuses_names_the_reason() {
    for is_primary in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("log.rdb"));
        let runtime = if is_primary {
            table(
                options.with_replication(ReplicationConfig::primary()),
                MANY,
                &[],
            )
        } else {
            table(options, MANY, &[])
        };
        let refuse = &runtime.db().store().test_fail_deferred_wal_append;
        refuse.store(true, Ordering::SeqCst);
        set_current_connection_id(1);
        let error = runtime.execute_query(ADD_ONE).map(drop).expect_err("log");
        let text = crate::api::client_facing_message(&error);
        assert!(text.contains("injected"), "primary {is_primary}: {text}");
        assert!(!refuse.load(Ordering::SeqCst), "primary {is_primary}");
        let changed = numbers(&runtime, 2, "SELECT id FROM t WHERE v + 0 = 1", "id");
        assert_eq!(changed, [0; 0], "primary {is_primary}");
        assert_eq!(on(&runtime, 1, ADD_ONE), Ok(MANY as u64));
    }
}

/// `other` is unique by an index, `id` by its key.
#[test]
fn a_unique_column_holds_over_all_blocks() {
    const UNIQUE: &str = "CREATE UNIQUE INDEX one_other ON t (other)";
    let start: Vec<i64> = (0..MANY).collect();
    let moved: Vec<i64> = start.iter().map(|n| n + 1).collect();
    for (column, more) in [("other", &[UNIQUE][..]), ("id", &[][..])] {
        let runtime = table(in_memory(), MANY, more);
        let set = |value: &str| {
            let sql = format!("UPDATE t SET {column} = {value}");
            on(&runtime, 1, &sql)
        };
        let all = || {
            let sql = format!("SELECT {column} FROM t");
            numbers(&runtime, 2, &sql, column)
        };
        // Onto values that no row has, and back.
        for value in ["+ 1000000", "- 1000000"] {
            let changed = set(&format!("{column} {value}"));
            assert_eq!(changed, Ok(MANY as u64), "{column} {value}");
        }
        assert_eq!(all(), start, "{column}");
        // Every row onto the value of the next one.
        let by_one = set(&format!("{column} + 1"));
        println!("RESULT {column}: each onto the next: {by_one:?}");
        let expected = if by_one.is_ok() { &moved } else { &start };
        assert_eq!(&all(), expected, "{column}: {by_one:?}");
        // One value in the first block and in the last.
        let (low, high) = (all()[0], all()[MANY as usize - 1]);
        let twice = set(&format!(
            "CASE WHEN {column} = {high} THEN {low} ELSE {column} END"
        ));
        println!("RESULT {column}: twice the same: {twice:?}");
        assert!(twice.is_err(), "{column}: two equal values");
        assert_eq!(&all(), expected, "{column}: refused, and changed");
    }
}

#[test]
fn updates_of_the_same_rows_are_all_kept() {
    const TURNS: i64 = 8;
    let runtime = table(in_memory(), MANY, &[INDEX]);
    let start = Arc::new(Barrier::new(3));
    let clients: Vec<_> = [11, 12, 13]
        .into_iter()
        .map(|client| {
            let (runtime, start) = (Arc::clone(&runtime), Arc::clone(&start));
            std::thread::spawn(move || {
                let mut refused = 0;
                start.wait();
                for _ in 0..TURNS {
                    while let Err(error) = on(&runtime, client, ADD_ONE) {
                        refused += 1;
                        let goes_on = error.contains("conflict") && refused < 1000;
                        assert!(goes_on, "{error}");
                    }
                }
                refused
            })
        })
        .collect();
    let clients = clients.into_iter().map(|client| client.join());
    let refused: Vec<i32> = clients.map(|client| client.expect("client")).collect();
    println!("RESULT three clients, the same rows: refused {refused:?}");
    let sql = format!("SELECT id FROM t WHERE v = {}", 3 * TURNS);
    assert_eq!(numbers(&runtime, 2, &sql, "id").len() as i64, MANY);
    let all = numbers(&runtime, 2, "SELECT COUNT(*) AS n FROM t", "n");
    assert_eq!(all, [MANY]);
}

/// A transaction that began before keeps the old values, also in an index.
#[test]
fn an_older_snapshot_keeps_the_old_values() {
    let runtime = table(in_memory(), MANY, &[INDEX]);
    on(&runtime, 5, "BEGIN").expect("begin");
    let count = |client: u64, value: i64| {
        let sql = format!("SELECT id FROM t WHERE v = {value}");
        numbers(&runtime, client, &sql, "id").len() as i64
    };
    assert_eq!(count(5, 0), MANY);
    for value in 1..=3 {
        assert_eq!(on(&runtime, 1, ADD_ONE), Ok(MANY as u64));
        runtime.try_reclaim_history_tick();
        let old = (count(5, 0), count(5, value));
        assert_eq!(old, (MANY, 0), "turn {value}");
        let new = (count(2, 0), count(2, value));
        assert_eq!(new, (0, MANY), "turn {value}");
    }
    on(&runtime, 5, "COMMIT").expect("commit");
    assert_eq!((count(5, 0), count(5, 3)), (0, MANY));
}

/// The rows of a large update are freed once they are stored. The indexes and
/// the change log still get every one of them, and the events a whole row.
#[test]
fn rows_freed_before_the_commit_are_announced() {
    use crate::replication::cdc::ChangeOperation;
    const EVENTS: &str = "ALTER TABLE t ENABLE EVENTS (UPDATE) TO changes";
    for (rows, is_primary, events, freed) in [
        (BLOCK, false, false, 0),
        (MANY, false, false, MANY),
        (MANY, true, false, MANY),
        (MANY, false, true, 0),
    ] {
        let case = format!("{rows} rows, primary: {is_primary}, events: {events}");
        let directory = tempfile::tempdir().expect("directory");
        let mut options = RedDBOptions::persistent(directory.path().join("freed.rdb"))
            .with_cdc_buffer_capacity(100_000);
        if is_primary {
            options = options.with_replication(ReplicationConfig::primary());
        }
        let mut more = vec![INDEX];
        more.extend(events.then_some(EVENTS));
        let runtime = table(options, rows, &more);
        let changes = || {
            let all = runtime.cdc_poll(0, usize::MAX).into_iter();
            let updates = all.filter(|change| change.operation == ChangeOperation::Update);
            let rows = updates.filter(|change| change.collection == "t");
            rows.map(|change| (change.entity_id, change.entity_kind))
                .collect::<Vec<_>>()
        };
        assert_eq!(changes(), [], "{case}");
        FREED_ROWS.set(0);
        assert_eq!(on(&runtime, 1, ADD_ONE), Ok(rows as u64), "{case}");
        assert_eq!(FREED_ROWS.get() as i64, freed, "{case}");
        for (value, expected) in [(0, 0), (1, rows)] {
            let sql = format!("SELECT id FROM t WHERE v = {value}");
            let found = numbers(&runtime, 2, &sql, "id").len();
            assert_eq!(found as i64, expected, "{case}: {sql}");
        }
        let changes = changes();
        assert_eq!(changes.len() as i64, rows, "{case}: change log");
        assert!(changes.iter().all(|(_, kind)| kind == "row"), "{case}");
        let ids: BTreeSet<u64> = changes.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids.len() as i64, rows, "{case}: rows in the change log");
    }
}

/// The rows are committed, one of them lacks its index entries, and the
/// statement reports that. No query may trust the indexes then.
#[test]
fn a_freed_row_without_index_entries_is_still_found() {
    let runtime = table(in_memory(), MANY, &[INDEX]);
    FREED_ROWS.set(0);
    FAIL_INDEX_ENTRY.set(true);
    let error = on(&runtime, 1, ADD_ONE).expect_err("index entry");
    assert!(error.contains("injected"), "{error}");
    assert_eq!(FREED_ROWS.get() as i64, MANY);
    for condition in ["v = 1", "v + 0 = 1"] {
        let sql = format!("SELECT id FROM t WHERE {condition}");
        assert_eq!(numbers(&runtime, 2, &sql, "id").len() as i64, MANY, "{sql}");
    }
}

/// More rows than a save writes as a delta. The log batch gives them up before
/// it is written.
const MORE_THAN_A_DELTA: i64 =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 100;

/// A start without a save, and one after a save, find all rows.
#[test]
fn an_update_whose_log_batch_is_freed_is_in_the_file() {
    const ROWS: i64 = MORE_THAN_A_DELTA;
    for is_primary in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("batch.rdb");
        let options = || {
            // Otherwise the statement asks for a save itself.
            let options = RedDBOptions::persistent(&path)
                .with_auto_checkpoint(0)
                .with_background_work(false);
            if is_primary {
                options.with_replication(ReplicationConfig::primary())
            } else {
                options
            }
        };
        let mut runtime = table(options(), ROWS, &[INDEX]);
        for (value, save) in [(1, false), (2, true)] {
            let case = format!("primary: {is_primary}, value {value}, save: {save}");
            assert_eq!(on(&runtime, 1, ADD_ONE), Ok(ROWS as u64), "{case}");
            if save {
                runtime.checkpoint().expect("save");
            }
            drop(runtime);
            runtime = Arc::new(RedDBRuntime::with_options(options()).expect("start again"));
            for condition in [format!("v = {value}"), format!("v + 0 = {value}")] {
                let sql = format!("SELECT id FROM t WHERE {condition}");
                let found = numbers(&runtime, 2, &sql, "id").len();
                assert_eq!(found as i64, ROWS, "{case}: {condition}");
            }
        }
    }
}

/// Nobody sends another statement, and no save by time is due.
fn saved_without_another_statement(is_primary: bool) {
    let directory = tempfile::tempdir().expect("directory");
    let mut options =
        RedDBOptions::persistent(directory.path().join("save.rdb")).with_auto_checkpoint(0);
    if is_primary {
        options = options.with_replication(ReplicationConfig::primary());
    }
    let runtime = table(options, MORE_THAN_A_DELTA, &[]);
    runtime.checkpoint().expect("save");
    let store = runtime.db().store();
    let asked = || store.volume_delta_telemetry().handoff_enqueued;

    let before = asked();
    assert_eq!(on(&runtime, 1, "UPDATE t SET v = 7 WHERE id < 10"), Ok(10));
    assert_eq!(asked(), before, "ten rows ask for no save");
    let copied = store.get_collection("t").expect("table").count() as u64;
    assert!(store.claim_save_after("t", copied).is_some());
    assert!(store.claim_save_after("t", copied / 100).is_none());
    let before = asked();

    assert_eq!(on(&runtime, 1, ADD_ONE), Ok(MORE_THAN_A_DELTA as u64));
    let started = std::time::Instant::now();
    while store.mutations_since_checkpoint("t") > 0 {
        assert!(started.elapsed().as_secs() < 60, "the rows are not saved");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(asked() > before);
    let changed = numbers(&runtime, 2, "SELECT id FROM t WHERE v = 1", "id").len();
    assert_eq!(changed as i64, MORE_THAN_A_DELTA - 10);
}

#[test]
fn a_large_update_is_saved_without_another_statement() {
    saved_without_another_statement(false);
}

/// A primary has no limit for the rows in memory that could ask for the save.
#[test]
fn a_large_update_is_saved_without_another_statement_on_a_primary() {
    saved_without_another_statement(true);
}

/// The last row takes the new value of the first one, which is in another block.
#[test]
fn an_update_refused_for_two_equal_values_changes_no_row() {
    let runtime = table(in_memory(), MANY, &[]);
    let last = MANY - 1;
    let sql = format!("UPDATE t SET one = CASE WHEN id = {last} THEN 100000 ELSE one + 100000 END");
    let refused = on(&runtime, 1, &sql).expect_err("two rows with one value");
    assert!(refused.to_lowercase().contains("unique"), "{refused}");
    let start: Vec<i64> = (0..MANY).collect();
    assert_eq!(numbers(&runtime, 2, "SELECT one FROM t", "one"), start);
}

/// A row as it comes from the table file, with its own names.
#[test]
fn a_row_without_its_copies_has_the_same_fields() {
    use crate::application::entity::AppliedEntityMutation;
    use crate::application::ports::entity_row_fields_snapshot;
    use crate::storage::{EntityData, EntityId, SegmentManager, UnifiedEntity};
    let rows = SegmentManager::new("t");
    rows.set_column_schema_if_empty(vec!["id".to_string(), "v".to_string()]);
    let version = |id: u64, v: i64| {
        let mut row = UnifiedEntity::table_row(EntityId::new(id), "t", 1, Vec::new());
        let EntityData::Row(data) = &mut row.data else {
            panic!("a row")
        };
        let fields = [("id", 1), ("v", v)].map(|(name, n)| (name.to_string(), Value::Integer(n)));
        data.named = Some(Box::new(fields.into_iter().collect()));
        row
    };
    let sorted = |mut fields: Vec<(String, Value)>| {
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        fields
    };
    let old = version(1, 0);
    let mut update = AppliedEntityMutation {
        autocommit_update: None,
        id: EntityId::new(2),
        collection: "t".to_string(),
        entity: version(2, 7),
        metadata: None,
        modified_columns: vec!["v".to_string()],
        persist_metadata: false,
        context_index_dirty: false,
        loaded_fields: entity_row_fields_snapshot(&old),
        replaced_entity: Some(old),
        replaced_entity_previous_xmax: 0,
    };
    let before = sorted(update.pre_mutation_fields().into_owned());
    let after = sorted(entity_row_fields_snapshot(&update.entity));
    update.give_up_copies(&rows);
    assert!(update.loaded_fields.is_empty());
    for row in [
        update.replaced_entity.as_ref().expect("old"),
        &update.entity,
    ] {
        let row = row.data.as_row().expect("a row");
        assert!(row.named.is_none() && row.schema.is_some());
    }
    assert_eq!(sorted(update.pre_mutation_fields().into_owned()), before);
    assert_eq!(sorted(entity_row_fields_snapshot(&update.entity)), after);
}
