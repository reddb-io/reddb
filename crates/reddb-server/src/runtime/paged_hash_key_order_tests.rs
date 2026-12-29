//! Which order the keys of an index have on disk, for new indexes, for those
//! of an older program, and for a folder that goes back to that program.
use super::*;
use crate::api::RedDBOptions;
use crate::runtime::index_store::hash_index_key;
use reddb_types::Value;
use std::path::Path;

fn open(path: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(options)
    })
    .expect("runtime")
}

/// What a program does that does not know the order.
fn as_before<T>(run: impl FnOnce() -> T) -> T {
    HASHED_KEYS_ONLY.set(true);
    let result = run();
    HASHED_KEYS_ONLY.set(false);
    result
}

fn run(runtime: &RedDBRuntime, sql: &str) -> usize {
    let found = runtime.execute_query(sql).expect(sql);
    found.result.records.len()
}

fn fill(runtime: &RedDBRuntime, ids: std::ops::RangeInclusive<i64>) {
    let rows: Vec<_> = ids
        .map(|id| format!("({id}, 'customer-{id:06}', {})", id % 7))
        .collect();
    let rows = rows.join(", ");
    run(
        runtime,
        &format!("INSERT INTO keyed (id, code, amount) VALUES {rows}"),
    );
}

fn create(runtime: &RedDBRuntime) {
    for sql in [
        "CREATE TABLE keyed (id BIGINT PRIMARY KEY, code TEXT, amount INTEGER)",
        "CREATE UNIQUE INDEX keyed_code ON keyed (code) USING HASH",
    ] {
        run(runtime, sql);
    }
}

/// The rows -3 to `last` are there once, and a key can't be taken twice.
fn check(runtime: &RedDBRuntime, last: i64, moment: &str) {
    for id in [-3, -1, 0, 1, last] {
        for filter in [format!("id = {id}"), format!("code = 'customer-{id:06}'")] {
            let sql = format!("SELECT id FROM keyed WHERE {filter}");
            assert_eq!(run(runtime, &sql), 1, "{moment}: {filter}");
        }
        for row in [
            format!("({id}, 'another', 0)"),
            format!("(900000, 'customer-{id:06}', 0)"),
        ] {
            let sql = format!("INSERT INTO keyed (id, code, amount) VALUES {row}");
            let answer = runtime.execute_query(&sql);
            assert!(answer.is_err(), "{moment}: a duplicate was stored: {row}");
        }
    }
    for id in [-4, last + 1] {
        for filter in [format!("id = {id}"), format!("code = 'customer-{id:06}'")] {
            let sql = format!("SELECT id FROM keyed WHERE {filter}");
            assert_eq!(run(runtime, &sql), 0, "{moment}: {filter}");
        }
    }
    let all = run(runtime, "SELECT id FROM keyed");
    assert_eq!(all as i64, last + 4, "{moment}");
}

/// The same, and no lookup had to read the table.
fn check_by_index(runtime: &RedDBRuntime, last: i64, moment: &str) {
    let before = SCANNING_LOOKUPS.get();
    check(runtime, last, moment);
    assert_eq!(SCANNING_LOOKUPS.get(), before, "{moment}: read the table");
}

/// Whether the index on disk stores the key of a row in its order. The key
/// must be there in one of the two forms.
fn in_order(
    runtime: &RedDBRuntime,
    (table, index): (&str, &str),
    order: &[KeyOrder],
    values: &[Value],
) -> bool {
    let store = runtime.db().store();
    let published = store
        .published_secondary_identity(table, index)
        .unwrap_or_else(|| panic!("{table}.{index} is not on disk"));
    let tree = store
        .secondary_index(table, index, &published)
        .expect("tree");
    let columns: Vec<String> = (0..values.len()).map(|n| format!("c{n}")).collect();
    let fields: Vec<_> = (columns.iter().cloned())
        .zip(values.iter().cloned())
        .collect();
    let raw = hash_index_key(&columns, &fields).expect("key");
    let hash: [u8; 32] = Sha256::digest(&raw).into();
    let mut ordered = hash;
    put_in_front(order, values.len() > 1, &raw, &mut ordered);
    let has = |key| tree.any_digest_present_sorted(&[key]).expect("read");
    let (has_hash, has_ordered) = (has(hash), has(ordered));
    assert_ne!(has_hash, has_ordered, "{table}.{index}: {values:?}");
    has_ordered
}

fn key_index(runtime: &RedDBRuntime, table: &str) -> String {
    let index = (runtime.index_store_ref())
        .find_index_for_column(table, "id")
        .expect("index on id");
    index.hash_lookup_name().into_owned()
}

/// The order of the primary key and of the unique index of `keyed`.
fn orders(runtime: &RedDBRuntime) -> (bool, bool) {
    let id = key_index(runtime, "keyed");
    (
        in_order(
            runtime,
            ("keyed", &id),
            &[KeyOrder::Signed],
            &[Value::BigInt(-3)],
        ),
        in_order(
            runtime,
            ("keyed", "keyed_code"),
            &[KeyOrder::Text],
            &[Value::text("customer-000001")],
        ),
    )
}

#[test]
fn a_new_table_stores_its_keys_in_order() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("new.rdb");
    let runtime = open(&path);
    create(&runtime);
    fill(&runtime, -3..=300);
    check(&runtime, 300, "in memory");
    runtime.flush().expect("first checkpoint");
    assert_eq!(orders(&runtime), (true, true));
    check(&runtime, 300, "after the first checkpoint");
    fill(&runtime, 301..=600);
    runtime.flush().expect("second checkpoint");
    assert_eq!(orders(&runtime), (true, true));
    drop(runtime);

    let runtime = open(&path);
    check_by_index(&runtime, 600, "after a start");
    run(&runtime, "ALTER TABLE keyed ADD COLUMN note TEXT");
    fill(&runtime, 601..=700);
    check(&runtime, 700, "with another column");
    // The rows since the last checkpoint come from the log.
    drop(runtime);
    let runtime = open(&path);
    check(&runtime, 700, "after a replay");
    runtime.flush().expect("third checkpoint");
    assert_eq!(orders(&runtime), (true, true));
    drop(runtime);
    check_by_index(&open(&path), 700, "after the last start");
}

#[test]
fn a_table_that_was_never_saved_gets_the_order_after_a_start() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("log.rdb");
    let runtime = open(&path);
    create(&runtime);
    fill(&runtime, -3..=300);
    drop(runtime);
    let runtime = open(&path);
    runtime.flush().expect("checkpoint");
    assert_eq!(orders(&runtime), (true, true));
    check(&runtime, 300, "after a replay");
}

#[test]
fn an_index_of_an_older_program_keeps_its_keys() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("old.rdb");
    as_before(|| {
        let runtime = open(&path);
        create(&runtime);
        fill(&runtime, -3..=300);
        runtime.flush().expect("old checkpoint");
        assert_eq!(orders(&runtime), (false, false));
    });

    let runtime = open(&path);
    check(&runtime, 300, "after the upgrade");
    fill(&runtime, 301..=600);
    runtime.flush().expect("checkpoint");
    assert_eq!(orders(&runtime), (false, false));
    check(&runtime, 600, "after a checkpoint");
    run(&runtime, "ALTER TABLE keyed ADD COLUMN note TEXT");
    fill(&runtime, 601..=700);
    // An index that is new gets the new order, also in an old table.
    run(
        &runtime,
        "CREATE INDEX keyed_amount ON keyed (amount) USING HASH",
    );
    runtime.flush().expect("checkpoint with another column");
    let amount = |runtime: &RedDBRuntime| {
        in_order(
            runtime,
            ("keyed", "keyed_amount"),
            &[KeyOrder::Signed],
            &[Value::Integer(5)],
        )
    };
    assert_eq!(orders(&runtime), (false, false));
    assert!(amount(&runtime));
    drop(runtime);

    let runtime = open(&path);
    check_by_index(&runtime, 700, "after the last start");
    assert_eq!(orders(&runtime), (false, false));
    assert!(amount(&runtime));
    assert_eq!(
        run(&runtime, "SELECT id FROM keyed WHERE amount = 5"),
        (-3..=700).filter(|id| id % 7 == 5).count()
    );
}

/// The older program does not know the order. It must not search the index in
/// its own way and answer "no such row".
#[test]
fn an_older_program_answers_right_and_builds_its_own_index() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("back.rdb");
    let runtime = open(&path);
    create(&runtime);
    fill(&runtime, -3..=300);
    runtime.flush().expect("checkpoint");
    assert_eq!(orders(&runtime), (true, true));
    drop(runtime);

    as_before(|| {
        let runtime = open(&path);
        check(&runtime, 300, "in the older program");
        fill(&runtime, 301..=400);
        check(&runtime, 400, "with rows of the older program");
        runtime.flush().expect("checkpoint of the older program");
        assert_eq!(orders(&runtime), (false, false));
        check(&runtime, 400, "after the checkpoint of the older program");
    });

    let runtime = open(&path);
    check(&runtime, 400, "back in this program");
    fill(&runtime, 401..=500);
    runtime.flush().expect("checkpoint");
    assert_eq!(orders(&runtime), (false, false));
    drop(runtime);
    check_by_index(&open(&path), 500, "after the last start");
}

#[test]
fn ids_and_pairs_of_columns_have_an_order_too() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("pairs.rdb");
    let id = |n: u128| {
        let text = format!("{:032x}", (0x0190_u128 << 112) + n);
        [0..8, 8..12, 12..16, 16..20, 20..32]
            .map(|part| text[part].to_string())
            .join("-")
    };
    let runtime = open(&path);
    for sql in [
        "CREATE TABLE ids (id UUID PRIMARY KEY, tenant INTEGER, name TEXT)",
        "CREATE UNIQUE INDEX ids_pair ON ids (tenant, name) USING HASH",
    ] {
        run(&runtime, sql);
    }
    let rows: Vec<_> = (0..300)
        .map(|n| format!("('{}', {}, 'n{n}')", id(n), n % 3))
        .collect();
    let rows = rows.join(", ");
    run(
        &runtime,
        &format!("INSERT INTO ids (id, tenant, name) VALUES {rows}"),
    );
    runtime.flush().expect("checkpoint");
    drop(runtime);

    let runtime = open(&path);
    let bytes = ((0x0190_u128 << 112) + 7).to_be_bytes();
    assert!(in_order(
        &runtime,
        ("ids", &key_index(&runtime, "ids")),
        &[KeyOrder::Uuid],
        &[Value::Uuid(bytes)],
    ));
    assert!(in_order(
        &runtime,
        ("ids", "ids_pair"),
        &[KeyOrder::Signed, KeyOrder::Text],
        &[Value::Integer(1), Value::text("n7")],
    ));
    for (filter, rows) in [
        (format!("id = '{}'", id(7)), 1),
        (format!("id = '{}'", id(300)), 0),
        ("tenant = 1 AND name = 'n7'".to_string(), 1),
        ("tenant = 2 AND name = 'n7'".to_string(), 0),
    ] {
        let sql = format!("SELECT name FROM ids WHERE {filter}");
        assert_eq!(run(&runtime, &sql), rows, "{filter}");
    }
    for row in [
        format!("('{}', 9, 'x')", id(7)),
        format!("('{}', 1, 'n7')", id(999)),
    ] {
        let sql = format!("INSERT INTO ids (id, tenant, name) VALUES {row}");
        assert!(runtime.execute_query(&sql).is_err(), "stored twice: {row}");
    }
}
