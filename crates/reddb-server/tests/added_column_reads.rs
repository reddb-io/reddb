//! Reads after `ALTER TABLE`: the column list of a table keeps its first form
//! until a restart, so every reader must check the columns of the row itself.

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

type Row = Vec<Option<i64>>;

fn run(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

fn rows(runtime: &RedDBRuntime, sql: &str, columns: &[&str]) -> Vec<Row> {
    let mut rows: Vec<Row> = runtime
        .execute_query(sql)
        .expect(sql)
        .result
        .records
        .iter()
        .map(|record| {
            columns
                .iter()
                .map(|column| match record.get(column) {
                    None | Some(Value::Null) => None,
                    Some(Value::Integer(value) | Value::BigInt(value)) => Some(*value),
                    other => panic!("{sql}: expected an integer {column}, found {other:?}"),
                })
                .collect()
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// Every form of a read that selects columns by name and has a condition.
fn assert_reads(runtime: &RedDBRuntime, table: &str, columns: &[&str], expected: &[Row]) {
    let list = columns.join(", ");
    for form in [
        "",
        "WHERE id > 0",
        "WHERE id BETWEEN 1 AND 100000",
        "WHERE id > 0 ORDER BY id",
        "WHERE id > 0 ORDER BY id LIMIT 100000",
        "WHERE id > 0 LIMIT 100000",
        "WHERE id >= 1 AND id < 100000",
    ] {
        let sql = format!("SELECT {list} FROM {table} {form}");
        assert_eq!(rows(runtime, &sql, columns), expected, "{sql}");
    }
    for row in expected.iter().take(20) {
        let id = row[0].expect("id");
        let sql = format!("SELECT {list} FROM {table} WHERE id = {id}");
        assert_eq!(rows(runtime, &sql, columns), [row.clone()], "{sql}");
        for (column, value) in columns.iter().zip(row) {
            let condition = match value {
                Some(value) => format!("{column} = {value}"),
                None => format!("{column} IS NULL"),
            };
            let condition = format!("{condition} AND id BETWEEN {id} AND {id}");
            let sql = format!("SELECT {list} FROM {table} WHERE {condition}");
            assert_eq!(rows(runtime, &sql, columns), [row.clone()], "{sql}");
        }
    }
    let copy = format!("copy_of_{table}");
    let definition = columns
        .iter()
        .map(|column| format!("{column} INT"))
        .collect::<Vec<_>>()
        .join(", ");
    run(
        runtime,
        &[
            &format!("CREATE TABLE {copy} ({definition})"),
            &format!("INSERT INTO {copy} ({list}) SELECT {list} FROM {table} WHERE id > 0"),
        ],
    );
    let sql = format!("SELECT * FROM {copy}");
    assert_eq!(rows(runtime, &sql, columns), expected, "copy of {table}");
    run(runtime, &[&format!("DROP TABLE {copy}")]);
}

#[test]
fn a_row_shows_every_added_column_before_and_after_a_restart() {
    let directory = tempfile::tempdir().expect("database directory");
    let path = directory.path().join("added.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
    let columns = ["id", "a", "b", "c"];
    let runtime = open();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a INT)",
            "INSERT INTO t (id, a) VALUES (1, 10), (2, 20)",
            "ALTER TABLE t ADD COLUMN b INT",
            "INSERT INTO t (id, a, b) VALUES (3, 30, 300)",
            "INSERT INTO t (id, a, b) VALUES (4, 40, 400), (5, 50, 500)",
        ],
    );
    let mut expected = vec![
        vec![Some(1), Some(10), None],
        vec![Some(2), Some(20), None],
        vec![Some(3), Some(30), Some(300)],
        vec![Some(4), Some(40), Some(400)],
        vec![Some(5), Some(50), Some(500)],
    ];
    assert_reads(&runtime, "t", &columns[..3], &expected);

    run(
        &runtime,
        &[
            "ALTER TABLE t ADD COLUMN c INT",
            "INSERT INTO t (id, a, b, c) VALUES (6, 60, 600, 6000)",
            "INSERT INTO t (c, id, b, a) VALUES (7000, 7, 700, 70)",
            "INSERT INTO t (id, c) VALUES (8, 8000)",
        ],
    );
    expected.iter_mut().for_each(|row| row.push(None));
    expected.extend([
        vec![Some(6), Some(60), Some(600), Some(6000)],
        vec![Some(7), Some(70), Some(700), Some(7000)],
        vec![Some(8), None, None, Some(8000)],
    ]);
    assert_reads(&runtime, "t", &columns, &expected);

    // An update of another column, and of the new one in an old row.
    run(
        &runtime,
        &[
            "UPDATE t SET a = 61 WHERE c = 6000",
            "UPDATE t SET c = 1000 WHERE id = 1",
            "DELETE FROM t WHERE c = 7000",
        ],
    );
    expected[5][1] = Some(61);
    expected[0][3] = Some(1000);
    expected.remove(6);
    assert_reads(&runtime, "t", &columns, &expected);

    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let runtime = open();
    assert_reads(&runtime, "t", &columns, &expected);
    run(
        &runtime,
        &[
            "INSERT INTO t (id, a, b, c) VALUES (9, 90, 900, 9000)",
            "ALTER TABLE t ADD COLUMN d INT",
            "INSERT INTO t (id, a, b, c, d) VALUES (10, 100, 1000, 10000, 100000)",
        ],
    );
    expected.push(vec![Some(9), Some(90), Some(900), Some(9000)]);
    expected.iter_mut().for_each(|row| row.push(None));
    expected.push(vec![
        Some(10),
        Some(100),
        Some(1000),
        Some(10000),
        Some(100000),
    ]);
    assert_reads(&runtime, "t", &["id", "a", "b", "c", "d"], &expected);
}

#[test]
fn a_row_keeps_its_columns_after_another_one_is_dropped_or_renamed() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(
        &runtime,
        &[
            "CREATE TABLE dropped (id INT, a INT, b INT)",
            "INSERT INTO dropped (id, a, b) VALUES (1, 10, 100)",
            "ALTER TABLE dropped DROP COLUMN a",
            "ALTER TABLE dropped ADD COLUMN c INT",
            // `c` now has the position that `b` had in the first row.
            "INSERT INTO dropped (id, b, c) VALUES (2, 200, 2000)",
            "INSERT INTO dropped (id, b, c) VALUES (3, 300, 3000), (4, 400, 4000)",
            "CREATE TABLE renamed (id INT, a INT)",
            "INSERT INTO renamed (id, a) VALUES (1, 10)",
            "ALTER TABLE renamed ADD COLUMN b INT",
            "INSERT INTO renamed (id, a, b) VALUES (2, 20, 200)",
            "ALTER TABLE renamed RENAME COLUMN b TO c",
            "INSERT INTO renamed (id, a, c) VALUES (3, 30, 300)",
        ],
    );
    let mut expected = vec![
        vec![Some(1), Some(100), None],
        vec![Some(2), Some(200), Some(2000)],
        vec![Some(3), Some(300), Some(3000)],
        vec![Some(4), Some(400), Some(4000)],
    ];
    assert_reads(&runtime, "dropped", &["id", "b", "c"], &expected);
    run(&runtime, &["DELETE FROM dropped WHERE b = 300"]);
    expected.remove(2);
    assert_reads(&runtime, "dropped", &["id", "b", "c"], &expected);

    // A row from before a rename keeps its value under the old name.
    let sql = "SELECT id, a, c FROM renamed WHERE id > 2";
    assert_eq!(
        rows(&runtime, sql, &["id", "a", "c"]),
        [vec![Some(3), Some(30), Some(300)]]
    );
}

#[test]
fn an_index_on_an_added_column_finds_the_rows_and_their_values() {
    for kind in ["BTREE", "HASH"] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        run(
            &runtime,
            &[
                "CREATE TABLE t (id INT, a INT)",
                "INSERT INTO t (id, a) VALUES (1, 10), (2, 20)",
                "ALTER TABLE t ADD COLUMN b INT",
                "INSERT INTO t (id, a, b) VALUES (3, 30, 300)",
                &format!("CREATE INDEX t_b ON t (b) USING {kind}"),
                &format!("CREATE INDEX t_id ON t (id) USING {kind}"),
                "INSERT INTO t (id, a, b) VALUES (4, 40, 400), (5, 50, 500)",
            ],
        );
        let mut expected = vec![
            vec![Some(1), Some(10), None],
            vec![Some(2), Some(20), None],
            vec![Some(3), Some(30), Some(300)],
            vec![Some(4), Some(40), Some(400)],
            vec![Some(5), Some(50), Some(500)],
        ];
        assert_reads(&runtime, "t", &["id", "a", "b"], &expected);
        for sql in [
            "SELECT id, a, b FROM t WHERE b BETWEEN 300 AND 500",
            "SELECT id, a, b FROM t WHERE b IN (300, 400, 500)",
            "SELECT id, a, b FROM t WHERE b > 0 ORDER BY b DESC LIMIT 3",
        ] {
            assert_eq!(
                rows(&runtime, sql, &["id", "a", "b"]),
                expected[2..],
                "{kind}: {sql}"
            );
        }
        run(
            &runtime,
            &[
                "UPDATE t SET b = 401 WHERE b = 400",
                "DELETE FROM t WHERE b = 300",
            ],
        );
        expected[3][2] = Some(401);
        expected.remove(2);
        assert_reads(&runtime, "t", &["id", "a", "b"], &expected);
    }
}

#[test]
fn another_connection_reads_the_added_column() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let columns = ["id", "a", "b"];
    set_current_connection_id(1);
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a INT)",
            "INSERT INTO t (id, a) VALUES (1, 10)",
        ],
    );
    set_current_connection_id(2);
    let expected = [vec![Some(1), Some(10)]];
    assert_reads(&runtime, "t", &columns[..2], &expected);
    run(&runtime, &["ALTER TABLE t ADD COLUMN b INT"]);
    set_current_connection_id(1);
    run(&runtime, &["INSERT INTO t (id, a, b) VALUES (2, 20, 200)"]);
    let expected = [
        vec![Some(1), Some(10), None],
        vec![Some(2), Some(20), Some(200)],
    ];
    for connection in [1, 2] {
        set_current_connection_id(connection);
        assert_reads(&runtime, "t", &columns, &expected);
    }
    clear_current_connection_id();
}

#[test]
fn a_large_table_shows_the_added_column() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let insert = |columns: &str, values: Vec<String>| {
        let sql = format!("INSERT INTO t ({columns}) VALUES {}", values.join(", "));
        runtime.execute_query(&sql).expect("insert rows");
    };
    run(&runtime, &["CREATE TABLE t (id INT, a INT)"]);
    for start in (1..=12_000).step_by(1_000) {
        insert(
            "id, a",
            (start..start + 1_000)
                .map(|id| format!("({id}, 1)"))
                .collect(),
        );
    }
    run(&runtime, &["ALTER TABLE t ADD COLUMN b INT"]);
    for start in (12_001..=13_000).step_by(500) {
        insert(
            "id, a, b",
            (start..start + 500)
                .map(|id| format!("({id}, 1, {id})"))
                .collect(),
        );
    }
    let expected: Vec<Row> = (1..=13_000)
        .map(|id| vec![Some(id), Some(1), (id > 12_000).then_some(id)])
        .collect();
    assert_reads(&runtime, "t", &["id", "a", "b"], &expected);
}
