//! The bulk frames write rows without an SQL statement. The rules of the table
//! hold for them too (B-1161), with and without a login, for one row and for
//! several, and for tables without a unique key.

use std::sync::Arc;

use reddb_types::Value;
use reddb_wire::legacy::{WireValue, MSG_BULK_OK};
use reddb_wire::redwire::{
    encode_bulk_binary_payload, encode_bulk_stream_rows_payload, encode_bulk_stream_start_payload,
};

use super::execution_context::{with_snapshot_bundle, SnapshotBundle};
use crate::api::RedDBOptions;
use crate::auth::{Role, UserId};
use crate::wire::listener::{
    handle_bulk_insert_binary, handle_bulk_insert_binary_prevalidated, handle_stream_commit,
    handle_stream_rows, handle_stream_start,
};
use crate::RedDBRuntime;

pub(super) const ROADS: [&str; 3] = ["binary", "prevalidated", "stream"];

pub(super) fn load(
    runtime: &RedDBRuntime,
    road: &str,
    columns: &[&str],
    rows: &[Vec<WireValue>],
) -> Result<(), String> {
    let payload = || encode_bulk_binary_payload("t", columns, rows).expect("payload");
    let answer = match road {
        "binary" => handle_bulk_insert_binary(runtime, &payload()),
        "prevalidated" => handle_bulk_insert_binary_prevalidated(runtime, &payload()),
        _ => {
            let mut session = None;
            let start = encode_bulk_stream_start_payload("t", columns).expect("start");
            handle_stream_start(&start, &mut session);
            let rows = encode_bulk_stream_rows_payload(rows, columns.len()).expect("rows");
            handle_stream_rows(runtime, &rows, &mut session);
            handle_stream_commit(runtime, &mut session)
        }
    };
    if answer.get(4) == Some(&MSG_BULK_OK) {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&answer[5..]).into_owned())
    }
}

/// Runs `check` for each road, without a login and as an administrator.
fn for_every_road(tables: &[&str], check: impl Fn(&RedDBRuntime, &str, &str)) {
    for road in ROADS {
        for login in [false, true] {
            let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            for sql in tables {
                runtime.execute_query(sql).expect(sql);
            }
            let name = format!("{road}, login {login}: {}", tables[tables.len() - 1]);
            if login {
                let admin = SnapshotBundle {
                    anonymous: false,
                    peer: Default::default(),
                    snapshot: None,
                    auth: Some(("admin".to_string(), Role::Admin)),
                    auth_principal: Some(UserId::platform("admin")),
                    tenant: None,
                };
                with_snapshot_bundle(&admin, || check(&runtime, road, &name));
            } else {
                check(&runtime, road, &name);
            }
        }
    }
}

fn stored(runtime: &RedDBRuntime, columns: &str) -> Vec<Vec<Option<Value>>> {
    let answer = runtime
        .execute_query(&format!("SELECT {columns} FROM t ORDER BY id"))
        .expect("rows");
    let names: Vec<&str> = columns.split(", ").collect();
    let records = answer.result.records.iter();
    records
        .map(|row| names.iter().map(|name| row.get(name).cloned()).collect())
        .collect()
}

#[test]
fn a_bulk_load_stores_no_row_against_a_rule() {
    let int = WireValue::I64;
    let text = |value: &str| WireValue::Text(value.to_string());
    let cases: [(&[&str], WireValue, WireValue); 6] = [
        (
            &["CREATE TABLE t (id INT, n INT NOT NULL)"],
            int(1),
            WireValue::Null,
        ),
        (
            &["CREATE TABLE t (id INT, n INT CHECK (n > 0))"],
            int(1),
            int(-1),
        ),
        (&["CREATE TABLE t (id INT, n INT UNIQUE)"], int(7), int(5)),
        (
            &["CREATE TABLE t (id INT, n INT)"],
            int(1),
            text("no number"),
        ),
        (
            &[
                "CREATE TABLE p (id INT PRIMARY KEY)",
                "INSERT INTO p (id) VALUES (1), (5)",
                "CREATE TABLE t (id INT, n INT, FOREIGN KEY (n) REFERENCES p (id))",
            ],
            int(1),
            int(2),
        ),
        (
            &["CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)"],
            int(1),
            WireValue::Null,
        ),
    ];
    for (tables, right, wrong) in cases {
        for_every_road(tables, |runtime, road, name| {
            let run = |rows: &[Vec<WireValue>]| load(runtime, road, &["id", "n"], rows);
            run(&[vec![int(1), int(5)]]).unwrap_or_else(|error| panic!("{name}: {error}"));
            assert!(run(&[vec![int(2), wrong.clone()]]).is_err(), "{name}");
            // The right rows of a wrong load are not stored either.
            let mixed = [vec![int(3), right.clone()], vec![int(4), wrong.clone()]];
            assert!(run(&mixed).is_err(), "{name}: with a right row");
            assert_eq!(stored(runtime, "id").len(), 1, "{name}");
            run(&[vec![int(3), right.clone()]]).unwrap_or_else(|error| panic!("{name}: {error}"));
        });
    }
}

#[test]
fn a_bulk_load_needs_every_column_without_a_default() {
    for_every_road(
        &["CREATE TABLE t (id INT, n INT NOT NULL)"],
        |runtime, road, name| {
            let rows = [vec![WireValue::I64(1)], vec![WireValue::I64(2)]];
            assert!(load(runtime, road, &["id"], &rows).is_err(), "{name}");
            assert!(load(runtime, road, &["id"], &rows[..1]).is_err(), "{name}");
            assert!(stored(runtime, "id").is_empty(), "{name}");
        },
    );
}

/// The same rows through `INSERT` are the measure.
#[test]
fn a_bulk_load_fills_the_columns_it_does_not_name() {
    for table in [
        "CREATE TABLE t (id INT, n INT DEFAULT 7, x TEXT DEFAULT 'a')",
        "CREATE TABLE t (id INT, n INT GENERATED ALWAYS AS (id * 2) STORED, x TEXT)",
        "CREATE TABLE t (id INT, n SERIAL, x TEXT)",
    ] {
        for rows in [1, 3] {
            let ids = 1..=rows;
            let inserted = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            inserted.execute_query(table).expect(table);
            let tuples: Vec<String> = ids.clone().map(|id| format!("({id})")).collect();
            inserted
                .execute_query(&format!("INSERT INTO t (id) VALUES {}", tuples.join(", ")))
                .expect("INSERT");
            let expected = stored(&inserted, "id, n, x");
            assert!(
                matches!(&expected[0][1], Some(value) if *value != Value::Null),
                "{table}: {expected:?}"
            );
            for_every_road(&[table], |runtime, road, name| {
                let rows: Vec<_> = ids.clone().map(|id| vec![WireValue::I64(id)]).collect();
                load(runtime, road, &["id"], &rows)
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
                assert_eq!(stored(runtime, "id, n, x"), expected, "{name}");
            });
        }
    }
}

/// A collection that nobody declared takes the rows as they are.
#[test]
fn a_bulk_load_can_still_make_its_own_collection() {
    use crate::application::ports::RuntimeEntityPort;
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let columns = Arc::new(vec!["id".to_string(), "n".to_string()]);
    let rows = vec![
        vec![Value::Integer(1), Value::Integer(5)],
        vec![Value::Integer(2), Value::text("text")],
    ];
    let count = runtime
        .create_rows_batch_prevalidated_columnar("t".into(), columns, rows)
        .expect("rows");
    assert_eq!(count, 2);
    assert_eq!(stored(&runtime, "id").len(), 2);
}
