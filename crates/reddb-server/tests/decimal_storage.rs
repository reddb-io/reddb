//! Cross-column writes must preserve the numeric value of a fixed-scale DECIMAL.
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(db: &RedDBRuntime, sql: &str) {
    db.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn values(db: &RedDBRuntime, table: &str, column: &str) -> Vec<Value> {
    let sql = format!("SELECT {column} FROM {table} ORDER BY id");
    db.execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .map(|r| r.get(column).expect("selected column").clone())
        .collect()
}

#[test]
fn decimal_columns_keep_their_value_after_reopen() {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("decimal.rdb");
    let open =
        || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open database");
    let db = open();
    run(&db, "CREATE TABLE src (id INT, d DECIMAL, v FLOAT)");
    run(
        &db,
        "INSERT INTO src (id, d) VALUES (1, '1.5'), (2, '-0.0001'), (3, 0), (4, 20)",
    );
    run(&db, "CREATE TABLE dst (id INT, v FLOAT, t TEXT)");
    run(
        &db,
        "INSERT INTO dst (id, v, t) SELECT id, d AS v, d AS t FROM src",
    );
    run(&db, "UPDATE src SET v = d");
    db.checkpoint().expect("checkpoint");
    drop(db);

    let db = open();
    let expected = [1.5, -0.0001, 0.0, 20.0].map(Value::Float);
    assert_eq!(values(&db, "dst", "v"), expected, "INSERT SELECT");
    assert_eq!(values(&db, "src", "v"), expected, "UPDATE");
    assert_eq!(
        values(&db, "dst", "t"),
        ["1.5000", "-0.0001", "0.0000", "20.0000"].map(Value::text)
    );
    assert_eq!(
        values(&db, "src", "d"),
        [15_000, -1, 0, 200_000].map(Value::Decimal)
    );
}

#[test]
fn typed_parameters_and_float_literals_agree() {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&db, "CREATE TABLE dst (id INT, v FLOAT)");
    run(&db, "INSERT INTO dst (id, v) VALUES (1, 1.5), (2, 0)");
    db.execute_query_with_params(
        "UPDATE dst SET v = $1 WHERE id = 2",
        &[Value::Decimal(15_000)],
    )
    .expect("update with a DECIMAL parameter");
    for (id, input) in [
        (3, Value::Decimal(15_000)),
        (4, Value::Float(1.5)),
        (5, Value::text("1.5")),
    ] {
        db.execute_query_with_params(
            "INSERT INTO dst (id, v) VALUES ($1, $2)",
            &[Value::Integer(id), input],
        )
        .expect("insert with a bound value");
    }
    assert_eq!(values(&db, "dst", "v"), vec![Value::Float(1.5); 5]);
}

#[test]
fn only_whole_decimals_fit_an_integer_column() {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&db, "CREATE TABLE src (id INT, d DECIMAL)");
    run(&db, "CREATE TABLE dst (id INT, v INT)");
    run(&db, "INSERT INTO src (id, d) VALUES (1, '1.5')");
    let copy = "INSERT INTO dst (id, v) SELECT id, d FROM src";
    assert!(db.execute_query(copy).is_err());
    run(&db, "UPDATE src SET d = 20");
    run(&db, copy);
    assert_eq!(values(&db, "dst", "v"), [Value::Integer(20)]);
}
