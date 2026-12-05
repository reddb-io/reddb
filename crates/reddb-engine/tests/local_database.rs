#[path = "support/codec_corpus.rs"]
#[allow(dead_code)]
mod codec_corpus;
#[path = "support/pager.rs"]
#[allow(dead_code)]
mod pager;

use reddb_engine::query::{local_database::LocalDatabase, local_read::LocalReadDatabase};
use reddb_types::Value;

type Database = LocalDatabase<pager::MemoryFile>;
fn create() -> Database {
    Database::create(pager::MemoryFile::default(), "sql.rdb", 1000).expect("create local database")
}
fn run(database: &mut Database, sql: &str) {
    database.query(sql, 2000).expect(sql);
}
fn rows(database: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    database.query(sql, 2000).expect(sql).rows
}
fn seed() -> Database {
    let mut database = create();
    run(&mut database, "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT NOT NULL, total INTEGER DEFAULT = 10)");
    run(
        &mut database,
        "INSERT INTO people (id, name) VALUES (1, 'Ana'), (2, 'Bia')",
    );
    database
}

#[test]
fn owner_queries_share_aggregate_window_and_distinct_semantics() {
    let mut db = create();
    run(
        &mut db,
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, team TEXT, amount INTEGER)",
    );
    run(
        &mut db,
        "INSERT INTO sales (id, team, amount) VALUES (1, 'a', 2), (2, 'a', 2), (3, 'b', NULL)",
    );
    let one = Value::Integer(1);
    let two = Value::Integer(2);
    assert_eq!(
        rows(&mut db, "SELECT COUNT(*) OVER (PARTITION BY team) AS n, COUNT(amount) OVER (PARTITION BY team) AS present FROM sales ORDER BY id"),
        [
            vec![two.clone(), two.clone()],
            vec![two.clone(), two.clone()],
            vec![one.clone(), Value::Integer(0)],
        ]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT COUNT(*), COUNT(amount), SUM(amount), SUM(DISTINCT amount) FROM sales"
        ),
        [vec![
            Value::Integer(3),
            two.clone(),
            Value::Integer(4),
            two.clone()
        ]]
    );
    assert_eq!(
        rows(&mut db, "SELECT COUNT(*) AS n FROM sales WHERE id < 0"),
        [vec![Value::Integer(0)]]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT team, COUNT(*) FROM sales GROUP BY team HAVING COUNT(*) > 1"
        ),
        [vec![Value::text("a"), two.clone()]]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT DISTINCT team FROM sales ORDER BY team LIMIT 1 OFFSET 1"
        ),
        [vec![Value::text("b")]]
    );
    assert_eq!(rows(&mut db, "SELECT ROW_NUMBER() OVER (PARTITION BY team ORDER BY id) AS pos FROM sales ORDER BY id"), [vec![one.clone()], vec![two.clone()], vec![one]]);
    run(&mut db, "BEGIN");
    run(&mut db, "DELETE FROM sales WHERE id = 3");
    assert_eq!(
        rows(&mut db, "SELECT COUNT(*) AS n FROM sales"),
        [vec![two]]
    );
    run(&mut db, "ROLLBACK");
    let mut reopened = Database::open(db.into_inner(), "sql.rdb").expect("reopen after rollback");
    assert_eq!(
        rows(&mut reopened, "SELECT COUNT(*) FROM sales"),
        [vec![Value::Integer(3)]]
    );
}

#[test]
fn owner_queries_use_the_embedded_scalar_corpus() {
    let mut database = create();
    let corpus: reddb_types::json::Value =
        reddb_types::json::from_str(include_str!("scalar-cases.json")).expect("scalar corpus");
    for case in corpus.as_array().expect("scalar cases") {
        let sql = case["sql"].as_str().expect("scalar SQL");
        assert_eq!(
            database.query(sql, 1000).expect(sql).to_json(),
            case["expected"],
            "{sql}"
        );
    }
    run(&mut database, "BEGIN");
    let bound = database
        .query_with_params("SELECT $1 + 2 AS n", &[Value::Integer(5)], 1000)
        .expect("bound expression");
    assert_eq!(bound.rows, [vec![Value::Integer(7)]]);
    assert!(database.query("SELECT 1 / 0", 1000).is_err());
    assert!(database.query("SELECT 1", 1000).is_err());
    run(&mut database, "ROLLBACK");
    assert_eq!(rows(&mut database, "SELECT 1"), [vec![Value::Integer(1)]]);
}

#[test]
fn inspection_filters_sources_before_caller_predicates_and_limits() {
    use reddb_engine::query::local_read::ReadScope;
    let mut database = create();
    run(
        &mut database,
        "CREATE TABLE files (id INTEGER PRIMARY KEY, tenant_id TEXT NOT NULL, body TEXT)",
    );
    run(&mut database, "INSERT INTO files VALUES (1, 'other', 'hidden'), (2, 'mine', 'clue'), (3, 'other', 'hidden too')");
    let scopes = [ReadScope {
        table: "files".into(),
        field: "tenant_id".into(),
        value: Value::text("mine"),
    }];
    for sql in [
        "SELECT body FROM files WHERE tenant_id = 'other' OR 1 = 1 ORDER BY id LIMIT 1",
        "SELECT f.body FROM files f ORDER BY f.id",
        "SELECT body FROM files WHERE body = $1",
    ] {
        let parameters = if sql.contains("$1") {
            vec![Value::text("clue")]
        } else {
            vec![]
        };
        assert_eq!(
            database
                .read_query(sql, &parameters, &scopes)
                .expect("scoped read")
                .rows,
            [vec![Value::text("clue")]]
        );
    }
    assert!(database
        .read_query("SELECT * FROM files", &[], &[])
        .is_err());
    let wrong = [ReadScope {
        table: "files".into(),
        field: "missing".into(),
        value: Value::text("mine"),
    }];
    assert!(database
        .read_query("SELECT * FROM files", &[], &wrong)
        .is_err());
    let duplicate = [
        ReadScope {
            table: "files".into(),
            field: "tenant_id".into(),
            value: Value::text("mine"),
        },
        ReadScope {
            table: "files".into(),
            field: "tenant_id".into(),
            value: Value::text("other"),
        },
    ];
    assert!(database
        .read_query("SELECT * FROM files", &[], &duplicate)
        .is_err());
}

#[test]
fn inspection_cannot_mutate_the_database_or_control_transactions() {
    use reddb_engine::query::local_read::ReadScope;
    let mut database = seed();
    let scopes = [ReadScope {
        table: "people".into(),
        field: "id".into(),
        value: Value::Integer(1),
    }];
    for sql in [
        "DELETE FROM people",
        "UPDATE people SET name = 'lost'",
        "INSERT INTO people VALUES (3, 'C', 1)",
        "CREATE TABLE stolen (id INTEGER)",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SELECT * FROM people; DELETE FROM people",
    ] {
        assert!(
            database.read_query(sql, &[], &scopes).is_err(),
            "must reject {sql}"
        );
    }
    assert_eq!(
        rows(&mut database, "SELECT name FROM people ORDER BY id"),
        [vec![Value::text("Ana")], vec![Value::text("Bia")]]
    );
    assert_eq!(database.catalog().expect("catalog").rows.len(), 3);
}

#[test]
fn catalog_tracks_real_contracts_and_transaction_rollback() {
    let mut database = seed();
    let expected = database.catalog().expect("catalog");
    assert_eq!(
        expected.columns,
        ["table_name", "column_name", "data_type", "nullable"]
    );
    assert!(expected
        .rows
        .iter()
        .all(|row| row[0] == Value::text("people")));
    run(&mut database, "BEGIN");
    run(
        &mut database,
        "CREATE TABLE provisional (id INTEGER PRIMARY KEY)",
    );
    assert_eq!(database.catalog().expect("staged catalog").rows.len(), 4);
    assert!(database.query("SELECT missing FROM people", 2000).is_err());
    assert!(database.catalog().is_err());
    run(&mut database, "ROLLBACK");
    let database = Database::open(database.into_inner(), "sql.rdb").expect("reopen");
    assert_eq!(
        database.catalog().expect("reopened catalog").rows,
        expected.rows
    );
}

#[test]
fn sql_crud_recovers_canonical_artifact() {
    let mut database = seed();
    assert_eq!(
        rows(&mut database, "SELECT rid FROM people ORDER BY id"),
        [
            vec![Value::UnsignedInteger(1024)],
            vec![Value::UnsignedInteger(1025)]
        ]
    );
    run(
        &mut database,
        "UPDATE people SET name = UPPER(name), total = total + 5 WHERE id = 1",
    );
    run(&mut database, "DELETE FROM people WHERE id = 2");
    let expected = vec![vec![
        Value::Integer(1),
        Value::text("ANA"),
        Value::Integer(15),
    ]];
    assert_eq!(
        rows(&mut database, "SELECT id, name, total FROM people"),
        expected
    );
    let mut database =
        Database::open(database.into_inner(), "sql.rdb").expect("reopen snapshot and WAL");
    assert_eq!(
        rows(&mut database, "SELECT id, name, total FROM people"),
        expected
    );
    let read = LocalReadDatabase::open(database.into_inner(), "sql.rdb")
        .expect("canonical reader interoperability");
    assert_eq!(
        read.query("SELECT id, name, total FROM people")
            .expect("shared SELECT")
            .rows,
        expected
    );
}

#[test]
fn commit_rollback_and_close_have_real_transaction_boundaries() {
    let mut database = seed();
    run(&mut database, "BEGIN");
    run(&mut database, "UPDATE people SET total = 99 WHERE id = 1");
    assert_eq!(
        rows(&mut database, "SELECT total FROM people WHERE id = 1"),
        [vec![Value::Integer(99)]]
    );
    run(&mut database, "ROLLBACK");
    assert_eq!(
        rows(&mut database, "SELECT total FROM people WHERE id = 1"),
        [vec![Value::Integer(10)]]
    );
    run(&mut database, "BEGIN");
    run(&mut database, "UPDATE people SET total = 22 WHERE id = 2");
    run(&mut database, "DELETE FROM people WHERE id = 1");
    run(&mut database, "COMMIT");
    run(&mut database, "BEGIN");
    run(&mut database, "UPDATE people SET total = 999");
    let mut database =
        Database::open(database.into_inner(), "sql.rdb").expect("close discards uncommitted state");
    assert_eq!(
        rows(&mut database, "SELECT id, total FROM people"),
        [vec![Value::Integer(2), Value::Integer(22)]]
    );
}

#[test]
fn schema_and_rows_commit_or_rollback_together() {
    let mut database = seed();
    run(&mut database, "BEGIN");
    run(&mut database, "CREATE TABLE extra (id INTEGER PRIMARY KEY)");
    run(&mut database, "INSERT INTO extra VALUES (7)");
    run(&mut database, "ROLLBACK");
    assert!(database.query("SELECT * FROM extra", 2000).is_err());
    run(&mut database, "BEGIN");
    run(&mut database, "CREATE TABLE extra (id INTEGER PRIMARY KEY)");
    run(&mut database, "INSERT INTO extra VALUES (8)");
    run(&mut database, "UPDATE people SET total = 55");
    run(&mut database, "COMMIT");
    let mut database = Database::open(database.into_inner(), "sql.rdb")
        .expect("catalog + rows recovered together");
    assert_eq!(
        rows(&mut database, "SELECT id FROM extra"),
        [vec![Value::Integer(8)]]
    );
    assert_eq!(
        rows(&mut database, "SELECT total FROM people ORDER BY id"),
        [vec![Value::Integer(55)], vec![Value::Integer(55)]]
    );
}

#[test]
fn rejected_batches_are_atomic_and_abort_explicit_transactions() {
    let mut database = seed();
    for sql in [
        "INSERT INTO people (id, name) VALUES (3, 'ok'), (1, 'duplicate')",
        "INSERT INTO people (id, name) VALUES (3, 'ok'), (4, NULL)",
        "UPDATE people SET id = 1",
        "UPDATE people SET total = 1 / (id - 2)",
        "UPDATE people SET missing = 1",
    ] {
        assert!(database.query(sql, 2000).is_err(), "{sql}");
    }
    assert_eq!(
        rows(&mut database, "SELECT id, total FROM people ORDER BY id"),
        [
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(10)]
        ]
    );
    run(&mut database, "BEGIN");
    run(
        &mut database,
        "INSERT INTO people (id, name) VALUES (3, 'staged')",
    );
    assert!(database
        .query(
            "INSERT INTO people (id, name) VALUES (1, 'duplicate')",
            2000
        )
        .is_err());
    assert!(database.query("COMMIT", 2000).is_err());
    assert!(database.query("SELECT * FROM people", 2000).is_err());
    run(&mut database, "ROLLBACK");
    assert_eq!(
        rows(&mut database, "SELECT id FROM people ORDER BY id"),
        [vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
}

#[test]
fn insert_checks_composite_keys_against_committed_and_staged_rows() {
    let mut database = create();
    run(
        &mut database,
        "CREATE TABLE pairs (id INT PRIMARY KEY, region TEXT, label TEXT, CONSTRAINT pair_key UNIQUE (region, label))",
    );
    run(
        &mut database,
        "INSERT INTO pairs VALUES (1, 'north', 'a'), (2, NULL, 'a'), (3, NULL, 'a')",
    );
    for sql in [
        "INSERT INTO pairs VALUES (4, 'south', 'a'), (5, 'north', 'a')",
        "INSERT INTO pairs VALUES (4, 'south', 'a'), (5, 'south', 'a')",
    ] {
        let error = database.query(sql, 2000).expect_err("reject duplicate key");
        assert!(error.to_string().contains("pair_key"), "{error}");
    }
    run(&mut database, "BEGIN");
    run(&mut database, "INSERT INTO pairs VALUES (4, 'south', 'a')");
    let error = database
        .query("INSERT INTO pairs VALUES (5, 'south', 'a')", 2000)
        .expect_err("reject a key already staged in the transaction");
    assert!(error.to_string().contains("pair_key"), "{error}");
    run(&mut database, "ROLLBACK");
    let mut database = LocalDatabase::open(database.into_inner(), "sql.rdb").expect("reopen");
    assert_eq!(
        rows(&mut database, "SELECT id FROM pairs ORDER BY id"),
        [1, 2, 3].map(|id| vec![Value::Integer(id)])
    );
}

#[test]
fn native_constraints_defaults_and_generated_fields_are_shared() {
    let mut database = create();
    run(&mut database, "CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER DEFAULT = 3 CHECK (qty > 0), doubled INTEGER GENERATED ALWAYS AS (qty * 2) STORED)");
    run(&mut database, "INSERT INTO items (id) VALUES (1)");
    assert_eq!(
        rows(&mut database, "SELECT qty, doubled FROM items"),
        [vec![Value::Integer(3), Value::Integer(6)]]
    );
    assert!(database
        .query("INSERT INTO items (id, qty) VALUES (2, -1)", 2000)
        .is_err());
    assert!(database
        .query("INSERT INTO items (id, doubled) VALUES (2, 7)", 2000)
        .is_err());
    run(&mut database, "UPDATE items SET qty = 5 WHERE id = 1");
    assert_eq!(
        rows(&mut database, "SELECT qty, doubled FROM items"),
        [vec![Value::Integer(5), Value::Integer(10)]]
    );
}

fn stage_schema_transaction(database: &mut Database) {
    run(database, "BEGIN");
    run(database, "CREATE TABLE extra (id INTEGER)");
    run(database, "INSERT INTO extra VALUES (8)");
    run(database, "UPDATE people SET total = 55");
}

#[test]
fn catalog_transaction_survives_every_interrupted_publication_barrier() {
    let baseline = seed().into_inner().durable.into_inner();
    let file = pager::MemoryFile::from_bytes(baseline.clone());
    let operations = file.operations.clone();
    let mut successful = Database::open(file, "sql.rdb").expect("baseline");
    stage_schema_transaction(&mut successful);
    operations.borrow_mut().clear();
    run(&mut successful, "COMMIT");
    let count = operations.borrow().len();
    assert!(count > 0);
    for fail_at in 1..=count {
        let mut file = pager::MemoryFile::from_bytes(baseline.clone());
        file.fail_at = Some(fail_at);
        let mut database = Database::open(file, "sql.rdb").expect("open before failure");
        stage_schema_transaction(&mut database);
        assert!(
            database.query("COMMIT", 2000).is_err(),
            "failure at {fail_at}"
        );
        assert!(
            database.query("SELECT * FROM people", 2000).is_err(),
            "failed I/O must fence the handle"
        );
        assert!(
            database.check_healthy().is_err(),
            "host backup reads must honor the publication fence"
        );
        let file = database.into_inner();
        for bytes in [file.bytes.into_inner(), file.durable.into_inner()] {
            let mut recovered = Database::open(pager::MemoryFile::from_bytes(bytes), "sql.rdb")
                .expect("old or new root must recover");
            let totals = rows(&mut recovered, "SELECT total FROM people ORDER BY id");
            let extra = recovered.query("SELECT id FROM extra", 2000);
            match extra {
                Ok(extra) => {
                    assert_eq!(extra.rows, [vec![Value::Integer(8)]]);
                    assert_eq!(totals, [vec![Value::Integer(55)], vec![Value::Integer(55)]]);
                }
                Err(_) => assert_eq!(totals, [vec![Value::Integer(10)], vec![Value::Integer(10)]]),
            }
        }
    }
}

#[test]
fn wal_transaction_never_recovers_a_partial_commit() {
    let baseline = seed().into_inner().durable.into_inner();
    let stage = |database: &mut Database| {
        run(database, "BEGIN");
        run(database, "UPDATE people SET total = 42 WHERE id = 1");
        run(database, "DELETE FROM people WHERE id = 2");
        run(
            database,
            "INSERT INTO people (id, name, total) VALUES (3, 'Caio', 77)",
        );
    };
    let file = pager::MemoryFile::from_bytes(baseline.clone());
    let operations = file.operations.clone();
    let mut database = Database::open(file, "sql.rdb").expect("baseline");
    stage(&mut database);
    operations.borrow_mut().clear();
    run(&mut database, "COMMIT");
    let count = operations.borrow().len();
    assert!(count > 0);
    for fail_at in 1..=count {
        let mut file = pager::MemoryFile::from_bytes(baseline.clone());
        file.fail_at = Some(fail_at);
        let mut database =
            Database::open(file, "sql.rdb").expect("baseline before interrupted WAL");
        stage(&mut database);
        assert!(database.query("COMMIT", 2000).is_err());
        assert!(database.query("SELECT * FROM people", 2000).is_err());
        let file = database.into_inner();
        for bytes in [file.bytes.into_inner(), file.durable.into_inner()] {
            let mut recovered = Database::open(pager::MemoryFile::from_bytes(bytes), "sql.rdb")
                .expect("recover interrupted WAL");
            let rows = rows(&mut recovered, "SELECT id, total FROM people ORDER BY id");
            let old = vec![
                vec![Value::Integer(1), Value::Integer(10)],
                vec![Value::Integer(2), Value::Integer(10)],
            ];
            let new = vec![
                vec![Value::Integer(1), Value::Integer(42)],
                vec![Value::Integer(3), Value::Integer(77)],
            ];
            assert!(
                rows == old || rows == new,
                "partial transaction after failure {fail_at}: {rows:?}"
            );
        }
    }
}

#[test]
fn unsupported_writes_fail_before_creating_catalog_or_rows() {
    let mut database = seed();
    for sql in [
        "CREATE TABLE bad (rid INTEGER)",
        "CREATE TABLE bad (value SECRET)",
        "CREATE TABLE red.bad (id INTEGER)",
        "INSERT INTO people (id, name) VALUES (3, 'x') RETURNING id",
        "INSERT INTO people (id, name) VALUES ($1, 'x')",
        "UPDATE people SET total = ABS()",
        "UPDATE people SET total = 12 LIMIT 1",
        "DELETE FROM people RETURNING id",
    ] {
        assert!(database.query(sql, 2000).is_err(), "{sql}");
    }
    assert!(database.query("SELECT * FROM bad", 2000).is_err());
    assert_eq!(
        rows(&mut database, "SELECT id FROM people ORDER BY id"),
        [vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
}

#[test]
fn positional_parameters_bind_crud_ast_and_recover_without_sql_interpolation() {
    let mut database = seed();
    let text = "O'Reilly'); DELETE FROM people; -- $1 \0 🦊";
    database
        .query_with_params(
            "INSERT INTO people (id, name) VALUES ($1, $2)",
            &[Value::Integer(3), Value::text(text)],
            2000,
        )
        .expect("bind values as literals");
    database
        .query_with_params(
            "UPDATE people SET total = total + $1 WHERE id = $2",
            &[Value::Integer(5), Value::Integer(3)],
            2000,
        )
        .expect("bound assignment and predicate");
    database
        .query_with_params(
            "DELETE FROM people WHERE id = ?1",
            &[Value::Integer(2)],
            2000,
        )
        .expect("numbered question placeholder");
    let mut database =
        Database::open(database.into_inner(), "sql.rdb").expect("recover bound writes");
    assert_eq!(
        database
            .query_with_params(
                "SELECT name, total FROM people WHERE id = $1 OR id = $1",
                &[Value::Integer(3)],
                2000,
            )
            .expect("reused bound index")
            .rows,
        [vec![Value::text(text), Value::Integer(15)]]
    );
    assert_eq!(
        rows(&mut database, "SELECT id FROM people ORDER BY id").len(),
        2
    );
}

#[test]
fn positional_parameters_preserve_scalar_types_and_bind_limit_offset() {
    let mut database = seed();
    for value in [
        Value::Null,
        Value::Boolean(true),
        Value::Integer(i64::MIN),
        Value::UnsignedInteger(u64::MAX),
        Value::Float(0.125),
        Value::text("$1"),
    ] {
        assert_eq!(
            database
                .query_with_params(
                    "SELECT $1 AS value FROM people WHERE id = 1",
                    std::slice::from_ref(&value),
                    2000,
                )
                .expect("bound literal projection")
                .rows,
            [vec![value]]
        );
    }
    assert_eq!(
        database
            .query_with_params(
                "SELECT '$1' AS quoted, id FROM people ORDER BY id LIMIT $1 OFFSET $2",
                &[Value::Integer(1), Value::Integer(1)],
                2000,
            )
            .expect("bind pagination, preserve quoted placeholder")
            .rows,
        [vec![Value::text("$1"), Value::Integer(2)]]
    );
}

#[test]
fn binding_failures_do_not_mutate_rows_and_abort_explicit_transactions() {
    use reddb_engine::query::local_database::MAX_QUERY_PARAMETERS;
    let mut database = seed();
    for (sql, parameters) in [
        (
            "INSERT INTO people (id, name) VALUES ($1, $2)",
            vec![Value::Integer(3)],
        ),
        (
            "DELETE FROM people WHERE id = $1",
            vec![Value::Integer(1), Value::Integer(2)],
        ),
        (
            "UPDATE people SET total = $2",
            vec![Value::Integer(1), Value::Integer(2)],
        ),
        ("SELECT id FROM people LIMIT $1", vec![Value::Integer(-1)]),
    ] {
        let error = database
            .query_with_params(sql, &parameters, 2000)
            .expect_err(sql);
        assert_eq!(error.code(), "INVALID_PARAMS");
    }
    assert!(database
        .query_with_params(
            "SELECT id FROM people",
            &vec![Value::Null; MAX_QUERY_PARAMETERS + 1],
            2000
        )
        .is_err());
    run(&mut database, "BEGIN");
    assert!(database
        .query_with_params("DELETE FROM people WHERE id = $1", &[], 2000)
        .is_err());
    assert!(database.query("COMMIT", 2000).is_err());
    run(&mut database, "ROLLBACK");
    assert_eq!(
        rows(&mut database, "SELECT id FROM people ORDER BY id"),
        [vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
}

#[test]
fn local_vault_reopen_rollback_and_locked_metadata() {
    let mut database = create();
    let key = database
        .vault_unlock("master password", true)
        .expect("initialize");
    run(&mut database, "CREATE TABLE profiles (name TEXT)");
    database
        .vault_put(&key, "admin", Some("a secret with tabs\tand\nnewlines"))
        .expect("put");
    run(&mut database, "BEGIN");
    run(&mut database, "INSERT INTO profiles VALUES ('pending')");
    database
        .vault_put(&key, "admin", Some("pending-secret"))
        .expect("pending");
    assert_eq!(
        database
            .vault_reveal(&key, "admin")
            .expect("read own write")
            .as_deref(),
        Some("pending-secret")
    );
    run(&mut database, "ROLLBACK");
    assert_eq!(
        database
            .vault_reveal(&key, "admin")
            .expect("rollback")
            .as_deref(),
        Some("a secret with tabs\tand\nnewlines")
    );
    assert!(rows(&mut database, "SELECT * FROM profiles").is_empty());
    let mut database = LocalDatabase::open(database.into_inner(), "sql.rdb").expect("reopen");
    assert_eq!(
        database
            .vault_keys(&key)
            .expect("session key survives file release"),
        ["admin"]
    );
    assert!(database.vault_unlock("wrong password", true).is_err());
    assert_eq!(database.catalog().expect("locked catalog").rows.len(), 1);
    assert!(database.query("SELECT * FROM red.local.vault", 0).is_err());
    let other = create()
        .vault_unlock("master password", true)
        .expect("other profile");
    assert!(database.vault_keys(&other).is_err());
    run(&mut database, "BEGIN");
    database
        .vault_put(&key, "admin", Some("abandoned plaintext"))
        .expect("stage");
    let file = database.into_inner();
    for secret in [
        "master password",
        "pending-secret",
        "abandoned plaintext",
        "a secret with tabs",
    ] {
        assert!(!file
            .bytes
            .borrow()
            .windows(secret.len())
            .any(|bytes| bytes == secret.as_bytes()));
    }
    let database = LocalDatabase::open(file, "sql.rdb").expect("drop discards transaction");
    assert_eq!(
        database
            .vault_reveal(&key, "admin")
            .expect("prior committed secret")
            .as_deref(),
        Some("a secret with tabs\tand\nnewlines")
    );
}

#[test]
fn local_vault_failure_boundaries_preserve_atomic_profile_and_secret() {
    let mut baseline = create();
    let key = baseline.vault_unlock("password", true).expect("initialize");
    run(&mut baseline, "CREATE TABLE profiles (name TEXT)");
    baseline
        .vault_put(&key, "admin", Some("old credential"))
        .expect("seed");
    let image = baseline.into_inner().durable.into_inner();
    let mut successful =
        LocalDatabase::open(pager::MemoryFile::from_bytes(image.clone()), "sql.rdb").expect("open");
    run(&mut successful, "BEGIN");
    run(
        &mut successful,
        "INSERT INTO profiles VALUES ('new profile')",
    );
    successful
        .vault_put(&key, "admin", Some("new credential"))
        .expect("stage");
    run(&mut successful, "COMMIT");
    let count = successful.into_inner().operations.borrow().len();
    for boundary in 1..=count {
        for prefix in [0, 1, 100] {
            let mut file = pager::MemoryFile::from_bytes(image.clone());
            file.fail_at = Some(boundary);
            file.fail_prefix = Some(prefix);
            let mut database = LocalDatabase::open(file, "sql.rdb").expect("open");
            run(&mut database, "BEGIN");
            run(&mut database, "INSERT INTO profiles VALUES ('new profile')");
            database
                .vault_put(&key, "admin", Some("new credential"))
                .expect("stage");
            let _ = database.query("COMMIT", 2000);
            let file = database.into_inner();
            for secret in ["old credential", "new credential", "password"] {
                assert!(!file
                    .bytes
                    .borrow()
                    .windows(secret.len())
                    .any(|bytes| bytes == secret.as_bytes()));
            }
            let mut recovered = LocalDatabase::open(
                pager::MemoryFile::from_bytes(file.durable.into_inner()),
                "sql.rdb",
            )
            .expect("recover");
            let profiles = rows(&mut recovered, "SELECT * FROM profiles");
            let secret = recovered.vault_reveal(&key, "admin").expect("reveal");
            assert_eq!(
                secret.as_deref(),
                Some(if profiles.is_empty() {
                    "old credential"
                } else {
                    "new credential"
                }),
                "boundary {boundary}/{prefix}"
            );
        }
    }
}
