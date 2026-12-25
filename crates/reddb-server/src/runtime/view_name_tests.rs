//! Views that read themselves or that share a name with a collection, and
//! statements that nest or join too much.

use super::continuous_materialized_view::{persist_descriptor, MaterializedViewDescriptor};
use super::*;
use crate::storage::query::nesting::{MAX_NESTED_LEVELS, STATEMENT_STACK_BYTES};
use reddb_rql::limits::MAX_CHAINED_JOINS;

/// Debug frames are several times larger than release frames. A release build
/// has to fit on the stack of a server thread.
fn with_large_stack(test: fn()) {
    let stack = if cfg!(debug_assertions) {
        8 * STATEMENT_STACK_BYTES
    } else {
        STATEMENT_STACK_BYTES
    };
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(test)
        .expect("test thread")
        .join()
        .expect("test");
}

fn ok(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn refused(runtime: &RedDBRuntime, sql: &str, reason: &str) {
    let error = runtime.execute_query(sql).expect_err(sql).to_string();
    assert!(error.contains(reason), "{sql}: {error}");
}

fn count(runtime: &RedDBRuntime, table: &str) -> usize {
    ok(runtime, &format!("SELECT * FROM {table}"))
        .result
        .records
        .len()
}

fn with_table_t() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    ok(&runtime, "CREATE TABLE t (id INTEGER, note TEXT)");
    ok(
        &runtime,
        "INSERT INTO t (id, note) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    );
    runtime
}

#[test]
fn chains_of_views_work_up_to_the_limit() {
    with_large_stack(|| {
        for (body, levels) in [
            ("SELECT * FROM {p}", 1),
            ("SELECT * FROM {p} WHERE id > 0", 1),
            ("SELECT DISTINCT ON (id) * FROM {p}", 1),
            ("SELECT * FROM t JOIN {p} ON t.id = {p}.id", 1),
            ("SELECT id FROM t WHERE id IN (SELECT id FROM {p})", 2),
            ("SELECT * FROM (SELECT * FROM {p}) s", 2),
        ] {
            let runtime = with_table_t();
            let last = MAX_NESTED_LEVELS / levels;
            let mut previous = "t".to_string();
            for n in 1..=last {
                let body = body.replace("{p}", &previous);
                ok(&runtime, &format!("CREATE VIEW v{n} AS {body}"));
                previous = format!("v{n}");
            }
            let rows = count(&runtime, &previous);
            assert!(rows == 3 || body.contains("JOIN"), "{body}: {rows} rows");
            let body = body.replace("{p}", &previous);
            refused(
                &runtime,
                &format!("CREATE VIEW too_deep AS {body}"),
                "nests more than 32 levels",
            );
            assert_eq!(count(&runtime, "t"), 3);
        }
    });
}

#[test]
fn joins_and_conditions_work_up_to_the_limit() {
    with_large_stack(|| {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        ok(&runtime, "CREATE TABLE t (id INTEGER, note TEXT)");
        ok(&runtime, "INSERT INTO t (id, note) VALUES (1, 'a')");
        let joins = |count: usize, join: &str| -> String {
            (0..count)
                .map(|n| join.replace("{n}", &n.to_string()))
                .collect()
        };
        for join in [
            " JOIN t j{n} ON t.id = j{n}.id",
            " LEFT JOIN t j{n} ON t.id = j{n}.id",
            " CROSS JOIN t j{n}",
        ] {
            let select = |count| format!("SELECT t.id FROM t{}", joins(count, join));
            let rows = ok(&runtime, &select(MAX_CHAINED_JOINS))
                .result
                .records
                .len();
            assert_eq!(rows, 1, "{join}");
            refused(
                &runtime,
                &select(MAX_CHAINED_JOINS + 1),
                "at most 256 joins",
            );
        }

        // The same number of joins, spread over views.
        let per_view = joins(MAX_CHAINED_JOINS / 16, " CROSS JOIN t j{n}");
        let mut previous = "t".to_string();
        for n in 1..=16 {
            ok(
                &runtime,
                &format!("CREATE VIEW v{n} AS SELECT {previous}.id FROM {previous}{per_view}"),
            );
            previous = format!("v{n}");
        }
        assert_eq!(count(&runtime, "v16"), 1);
        refused(
            &runtime,
            "SELECT v16.id FROM v16 CROSS JOIN t",
            "chains more than 256 joins",
        );

        // As many conditions as a statement can hold.
        for (sql, rows) in [
            (
                format!(
                    "SELECT * FROM t WHERE id = 1{}",
                    " AND id = 1".repeat(2_000)
                ),
                1,
            ),
            (
                format!(
                    "SELECT * FROM t WHERE id = 1{}",
                    " OR note = 'b'".repeat(2_000)
                ),
                1,
            ),
        ] {
            assert_eq!(ok(&runtime, &sql).result.records.len(), rows);
        }
        let update = format!(
            "UPDATE t SET note = 'b' WHERE id = 1{}",
            " AND id = 1".repeat(2_000)
        );
        assert_eq!(ok(&runtime, &update).affected_rows, 1);
    });
}

#[test]
fn a_view_made_deeper_by_replacing_one_below_it_is_refused_when_read() {
    with_large_stack(|| {
        let runtime = with_table_t();
        ok(&runtime, "CREATE VIEW v1 AS SELECT * FROM t");
        for n in 2..=MAX_NESTED_LEVELS {
            let below = n - 1;
            ok(
                &runtime,
                &format!("CREATE VIEW v{n} AS SELECT * FROM v{below}"),
            );
        }
        assert_eq!(count(&runtime, "v32"), 3);
        ok(&runtime, "CREATE VIEW w AS SELECT * FROM t");
        ok(&runtime, "CREATE OR REPLACE VIEW v1 AS SELECT * FROM w");
        assert_eq!(count(&runtime, "v31"), 3);
        for sql in [
            "SELECT * FROM v32",
            "SELECT * FROM t JOIN v32 ON t.id = v32.id",
            "DELETE FROM t WHERE id IN (SELECT id FROM v32)",
            "UPDATE t SET note = 'x' WHERE id IN (SELECT id FROM v32)",
            "INSERT INTO t (id, note) SELECT id, note FROM v32",
        ] {
            refused(&runtime, sql, "nests more than 32 levels");
        }
        assert_eq!(count(&runtime, "t"), 3);
    });
}

#[test]
fn with_parts_work_up_to_the_limit() {
    with_large_stack(|| {
        let runtime = with_table_t();
        let query = |parts: usize| {
            let mut sql = "WITH c0 AS (SELECT * FROM t)".to_string();
            for n in 1..parts {
                sql.push_str(&format!(", c{n} AS (SELECT * FROM c{})", n - 1));
            }
            format!("{sql} SELECT * FROM c{}", parts - 1)
        };
        let result = ok(&runtime, &query(MAX_NESTED_LEVELS));
        assert_eq!(result.result.records.len(), 3);
        refused(
            &runtime,
            &query(MAX_NESTED_LEVELS + 1),
            "nests more than 32 levels",
        );
    });
}

#[test]
fn a_view_that_reads_itself_is_refused_when_created_and_when_read() {
    with_large_stack(|| {
        let runtime = with_table_t();
        for body in [
            "SELECT * FROM a",
            "SELECT id FROM t WHERE id IN (SELECT id FROM a)",
            "SELECT id, (SELECT id FROM a LIMIT 1) AS x FROM t",
            "SELECT id FROM t ORDER BY (SELECT id FROM a LIMIT 1)",
            "SELECT id FROM t UNION ALL SELECT id FROM a",
            "SELECT * FROM t JOIN a ON t.id = a.id",
        ] {
            refused(
                &runtime,
                &format!("CREATE VIEW a AS {body}"),
                "reads itself",
            );
            // As if a definition had slipped in without the check.
            let parsed = reddb_rql::parse(&format!("CREATE VIEW a AS {body}")).expect(body);
            let reddb_rql::ast::QueryExpr::CreateView(view) = parsed.query else {
                panic!("{body}");
            };
            runtime
                .inner
                .views
                .write()
                .insert("a".into(), Arc::new(view));
            for sql in [
                "SELECT * FROM a",
                "SELECT * FROM t JOIN a ON t.id = a.id",
                "SELECT * FROM (SELECT * FROM a) s",
                "WITH c AS (SELECT * FROM a) SELECT * FROM c",
                "SELECT id FROM t WHERE id IN (SELECT id FROM a)",
                "INSERT INTO t (id) SELECT id FROM a",
                "UPDATE t SET note = 'x' WHERE id IN (SELECT id FROM a)",
                "DELETE FROM t WHERE id IN (SELECT id FROM a)",
                "CREATE VIEW b AS SELECT * FROM a",
                "CREATE MATERIALIZED VIEW m AS SELECT * FROM a",
            ] {
                refused(&runtime, sql, "view `a` reads itself (a -> a)");
            }
            assert_eq!(count(&runtime, "t"), 3);
            ok(&runtime, "DROP VIEW a");
        }
    });
}

#[test]
fn replacing_or_recreating_a_view_cannot_close_a_cycle() {
    let runtime = with_table_t();
    ok(&runtime, "CREATE VIEW a AS SELECT * FROM t");
    ok(&runtime, "CREATE VIEW b AS SELECT * FROM a");
    let cycle = "view `a` reads itself (a -> b -> a)";
    refused(
        &runtime,
        "CREATE OR REPLACE VIEW a AS SELECT * FROM b",
        cycle,
    );
    assert_eq!(count(&runtime, "b"), 3);
    ok(&runtime, "DROP VIEW a");
    refused(&runtime, "CREATE VIEW a AS SELECT * FROM b", cycle);
    ok(&runtime, "CREATE VIEW a AS SELECT * FROM t");
    assert_eq!(count(&runtime, "b"), 3);

    // A materialized view is read from its rows, so it ends the circle.
    ok(&runtime, "CREATE MATERIALIZED VIEW m AS SELECT * FROM t");
    ok(&runtime, "REFRESH MATERIALIZED VIEW m");
    ok(&runtime, "CREATE VIEW over_m AS SELECT * FROM m");
    ok(
        &runtime,
        "CREATE OR REPLACE MATERIALIZED VIEW m AS SELECT * FROM over_m",
    );
    ok(&runtime, "SELECT * FROM over_m");
}

#[test]
fn a_view_and_a_collection_cannot_share_a_name() {
    with_large_stack(|| {
        let runtime = with_table_t();
        for sql in [
            "CREATE VIEW t AS SELECT * FROM t",
            "CREATE OR REPLACE VIEW t AS SELECT * FROM other",
            "CREATE MATERIALIZED VIEW t AS SELECT * FROM t WHERE id = 1",
            "CREATE OR REPLACE MATERIALIZED VIEW t AS SELECT * FROM t WHERE id = 1",
        ] {
            refused(&runtime, sql, "collection t already exists");
        }
        // There is no such view, and `t` keeps its rows.
        refused(&runtime, "DROP MATERIALIZED VIEW t", "does not exist");
        ok(&runtime, "DROP MATERIALIZED VIEW IF EXISTS t");
        assert_eq!(count(&runtime, "t"), 3);

        ok(&runtime, "CREATE VIEW v AS SELECT * FROM t");
        for sql in [
            "CREATE TABLE v (id INTEGER)",
            "CREATE TABLE IF NOT EXISTS v (id INTEGER)",
            "CREATE QUEUE v",
            "CREATE VECTOR v DIM 3",
            "CREATE TIMESERIES v",
            "CREATE GRAPH v",
        ] {
            refused(&runtime, sql, "view v already exists");
        }
        assert_eq!(count(&runtime, "v"), 3);
        ok(&runtime, "DROP VIEW v");
        ok(&runtime, "CREATE TABLE v (id INTEGER)");
        assert_eq!(count(&runtime, "t"), 3);
    });
}

/// An `INSERT` into a view used to answer that a row was stored, in a hidden
/// collection with the name of the view.
#[test]
fn a_view_takes_no_writes() {
    use crate::application::entity::{CreateRowInput, CreateRowsBatchInput, DeleteEntityInput};
    use crate::application::ports::RuntimeEntityPort;

    with_large_stack(|| {
        let runtime = with_table_t();
        ok(&runtime, "CREATE VIEW v AS SELECT * FROM t");
        ok(&runtime, "CREATE MATERIALIZED VIEW m AS SELECT * FROM t");
        ok(&runtime, "REFRESH MATERIALIZED VIEW m");
        for view in ["v", "m"] {
            let reason = format!("{view} is a view and takes no writes");
            for sql in [
                "INSERT INTO {v} (id, note) VALUES (4, 'd')",
                "INSERT INTO {v} (id, note) SELECT id, note FROM t",
                "INSERT INTO {v} DOCUMENT VALUES ({\"id\": 4})",
                "UPDATE {v} SET note = 'x' WHERE id = 1",
                "UPDATE {v} SET note = 'x'",
                "DELETE FROM {v} WHERE id = 1",
                "DELETE FROM {v}",
            ] {
                refused(&runtime, &sql.replace("{v}", view), &reason);
            }

            // HTTP, gRPC and the bulk commands do not use SQL.
            let row = || CreateRowInput {
                collection: view.to_string(),
                fields: vec![("id".to_string(), reddb_types::Value::Integer(4))],
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            };
            let one = runtime.create_row(row()).expect_err("one row");
            assert!(one.to_string().contains(&reason), "{one}");
            let batch = runtime
                .create_rows_batch(CreateRowsBatchInput {
                    collection: view.to_string(),
                    rows: vec![row(), row()],
                    suppress_events: false,
                })
                .expect_err("rows");
            assert!(batch.to_string().contains(&reason), "{batch}");
            let columns = runtime
                .create_rows_batch_columnar(
                    view.to_string(),
                    Arc::new(vec!["id".to_string()]),
                    vec![vec![reddb_types::Value::Integer(4)]],
                )
                .expect_err("columns");
            assert!(columns.to_string().contains(&reason), "{columns}");
            let delete = runtime
                .delete_entity(DeleteEntityInput {
                    collection: view.to_string(),
                    id: crate::storage::EntityId::new(1),
                })
                .expect_err("delete");
            assert!(delete.to_string().contains(&reason), "{delete}");
            assert_eq!(count(&runtime, view), 3, "{view}");
        }

        // Nothing was made with the name of the view.
        assert!(runtime.db().store().get_collection("v").is_none());
        // The table takes writes, and the refresh still replaces the rows.
        ok(&runtime, "INSERT INTO t (id, note) VALUES (4, 'd')");
        ok(&runtime, "REFRESH MATERIALIZED VIEW m");
        assert_eq!(count(&runtime, "v"), 4);
        assert_eq!(count(&runtime, "m"), 4);
        ok(&runtime, "DROP VIEW v");
        ok(&runtime, "INSERT INTO v (id) VALUES (1)");
        assert_eq!(count(&runtime, "v"), 1);
    });
}

/// A stored view can have the name of an existing table. Neither a refresh nor
/// `DROP` changes that table.
#[test]
fn a_view_stored_over_a_table_by_an_older_version_leaves_the_table_alone() {
    with_large_stack(|| {
        for bounded in [false, true] {
            for table in [
                "CREATE TABLE t (id INTEGER, note TEXT)",
                // Created by its first INSERT.
                "INSERT INTO t (id, note) VALUES (0, 'x')",
            ] {
                let directory = tempfile::tempdir().expect("directory");
                let options = RedDBOptions::persistent(directory.path().join("views.rdb"))
                    .with_bounded_disk_residency(bounded);
                let rows = {
                    let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
                    ok(&runtime, table);
                    ok(
                        &runtime,
                        "INSERT INTO t (id, note) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
                    );
                    ok(
                        &runtime,
                        "CREATE MATERIALIZED VIEW good AS SELECT * FROM t REFRESH EVERY 1ms",
                    );
                    ok(&runtime, "REFRESH MATERIALIZED VIEW good");
                    persist_descriptor(
                        runtime.db().store().as_ref(),
                        &MaterializedViewDescriptor {
                            name: "t".into(),
                            source_sql: "CREATE MATERIALIZED VIEW t AS SELECT * FROM t WHERE id = 1 REFRESH EVERY 1ms".into(),
                            source_collections: vec!["t".into()],
                            refresh_every_ms: Some(1),
                            retention_duration_ms: None,
                            owner: None,
                        },
                    )
                    .expect("definition");
                    runtime.checkpoint().expect("checkpoint");
                    count(&runtime, "t")
                };

                let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen");
                std::thread::sleep(std::time::Duration::from_millis(5));
                ok(&runtime, "DELETE FROM t WHERE id = 3");
                runtime.refresh_due_materialized_views();
                assert_eq!(count(&runtime, "t"), rows - 1, "{table}");
                assert_eq!(count(&runtime, "good"), rows - 1, "{table}");
                for sql in [
                    "REFRESH MATERIALIZED VIEW t",
                    "CREATE OR REPLACE MATERIALIZED VIEW t AS SELECT * FROM t WHERE id = 1",
                ] {
                    assert!(runtime.execute_query(sql).is_err(), "{sql}");
                    assert_eq!(count(&runtime, "t"), rows - 1, "{sql}");
                }
                // Scripts that run at every start must not begin to fail.
                ok(
                    &runtime,
                    "CREATE TABLE IF NOT EXISTS t (id INTEGER, note TEXT)",
                );
                assert_eq!(count(&runtime, "t"), rows - 1, "{table}");
                ok(&runtime, "DROP MATERIALIZED VIEW t");
                assert_eq!(count(&runtime, "t"), rows - 1, "{table}");
                drop(runtime);

                let runtime = RedDBRuntime::with_options(options).expect("open again");
                assert_eq!(count(&runtime, "t"), rows - 1, "{table}");
                let views = runtime.materialized_view_metadata();
                assert_eq!(views.len(), 1);
                assert_eq!(views[0].name, "good");
                ok(&runtime, "DROP MATERIALIZED VIEW good");
                refused(&runtime, "SELECT * FROM good", "not found");
            }
        }
    });
}

/// A collection from before contracts existed has none. It keeps its rows, also
/// when a view has its name.
#[test]
fn a_view_stored_over_a_collection_without_a_contract_leaves_its_rows_alone() {
    with_large_stack(|| {
        for bounded in [false, true] {
            for contract_of_a_view in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let options = RedDBOptions::persistent(directory.path().join("views.rdb"))
                    .with_bounded_disk_residency(bounded);
                {
                    let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
                    ok(&runtime, "INSERT INTO source (id) VALUES (1)");
                    let store = runtime.db().store();
                    for id in 1..=3 {
                        let mut row = crate::storage::UnifiedEntity::table_row(
                            crate::storage::EntityId::new(0),
                            "old",
                            0,
                            vec![reddb_types::Value::Integer(id)],
                        );
                        row.created_at = 1_700_000_000;
                        store.insert_auto("old", row).expect("row");
                    }
                    assert!(runtime.db().collection_contract("old").is_none());
                    if contract_of_a_view {
                        runtime
                            .ensure_materialized_view_backing("old")
                            .expect("contract");
                    }
                    persist_descriptor(
                        store.as_ref(),
                        &MaterializedViewDescriptor {
                            name: "old".into(),
                            source_sql: "CREATE MATERIALIZED VIEW old AS SELECT * FROM source REFRESH EVERY 1ms".into(),
                            source_collections: vec!["source".into()],
                            refresh_every_ms: Some(1),
                            retention_duration_ms: None,
                            owner: None,
                        },
                    )
                    .expect("definition");
                    runtime.checkpoint().expect("checkpoint");
                }

                let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen");
                std::thread::sleep(std::time::Duration::from_millis(5));
                runtime.refresh_due_materialized_views();
                assert_eq!(count(&runtime, "old"), 3);
                let views = runtime.materialized_view_metadata();
                assert_eq!(views.len(), 1);
                let error = views[0].last_error.as_deref().expect("reason");
                assert!(error.contains("existed first"), "{error}");
                for sql in [
                    "REFRESH MATERIALIZED VIEW old",
                    "CREATE OR REPLACE MATERIALIZED VIEW old AS SELECT * FROM source",
                ] {
                    assert!(runtime.execute_query(sql).is_err(), "{sql}");
                    assert_eq!(count(&runtime, "old"), 3, "{sql}");
                }
                ok(&runtime, "DROP MATERIALIZED VIEW old");
                assert_eq!(count(&runtime, "old"), 3);
                drop(runtime);

                let runtime = RedDBRuntime::with_options(options).expect("open again");
                assert_eq!(count(&runtime, "old"), 3);
                assert!(runtime.materialized_view_metadata().is_empty());
            }
        }
    });
}

/// The rows stored for `name`, whatever its row policies are.
fn stored(runtime: &RedDBRuntime, name: &str) -> usize {
    runtime
        .db()
        .store()
        .get_collection(name)
        .map_or(0, |collection| collection.count())
}

/// What `ALTER TABLE` did in older versions to the contract of a view.
fn alter_like_an_older_version(runtime: &RedDBRuntime, name: &str) {
    let db = runtime.db();
    let mut contract = db.collection_contract(name).expect("contract");
    contract
        .table_def
        .get_or_insert_with(|| reddb_types::TableDef::new(name.to_string()));
    contract.version += 1;
    db.save_collection_contract(contract).expect("altered");
}

fn rows_of(runtime: &RedDBRuntime, name: &str) -> Vec<crate::storage::UnifiedEntity> {
    let rows = runtime.db().store().query_all(|_| true);
    rows.into_iter()
        .filter(|(collection, _)| collection == name)
        .map(|(_, row)| row)
        .collect()
}

fn refuses_writes(runtime: &RedDBRuntime) {
    for sql in [
        "INSERT INTO m (id) VALUES (9)",
        "UPDATE m SET note = 'x'",
        "DELETE FROM m",
    ] {
        refused(runtime, sql, "takes no writes");
    }
}

/// Like a bulk command of the binary protocol: these rows have no transaction,
/// as the rows of a refresh.
fn bulk_insert(runtime: &RedDBRuntime, name: &str) {
    use crate::application::ports::RuntimeEntityPort;

    let inserted = runtime
        .create_rows_batch_columnar_with_outputs(
            name.to_string(),
            Arc::new(vec!["id".to_string()]),
            vec![
                vec![reddb_types::Value::Integer(20)],
                vec![reddb_types::Value::Integer(21)],
            ],
        )
        .expect("bulk insert");
    assert_eq!(inserted.len(), 2);
    let rows = rows_of(runtime, name);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.xmin == 0 && row.xmax == 0));
}

/// Any `ALTER TABLE` on a materialized view used to stop every later refresh.
#[test]
fn a_materialized_view_is_refreshed_after_alter_table() {
    with_large_stack(|| {
        for operation in [
            "ENABLE ROW LEVEL SECURITY",
            "ADD COLUMN extra INTEGER",
            "ADD COLUMN extra INTEGER DEFAULT 7",
            "SET DESCRIPTION 'notes'",
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(directory.path().join("views.rdb"));
            {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
                ok(&runtime, "CREATE TABLE t (id INTEGER, note TEXT)");
                ok(&runtime, "INSERT INTO t (id, note) VALUES (1, 'a')");
                ok(&runtime, "CREATE MATERIALIZED VIEW m AS SELECT * FROM t");
                ok(&runtime, "REFRESH MATERIALIZED VIEW m");
                ok(&runtime, "CREATE POLICY second ON m USING (id = 2)");
                ok(&runtime, &format!("ALTER TABLE m {operation}"));
                ok(&runtime, "INSERT INTO t (id, note) VALUES (2, 'b')");
                ok(&runtime, "REFRESH MATERIALIZED VIEW m");
                assert_eq!(stored(&runtime, "m"), 2, "{operation}");
                refuses_writes(&runtime);
                runtime.checkpoint().expect("checkpoint");
            }

            let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen");
            refuses_writes(&runtime);
            ok(&runtime, "INSERT INTO t (id, note) VALUES (3, 'c')");
            ok(&runtime, "REFRESH MATERIALIZED VIEW m");
            assert_eq!(stored(&runtime, "m"), 3, "{operation}");
            // The policy is still there after both refreshes.
            let visible = if operation.starts_with("ENABLE") {
                1
            } else {
                3
            };
            assert_eq!(count(&runtime, "m"), visible, "{operation}");
            refuses_writes(&runtime);
            ok(
                &runtime,
                "CREATE OR REPLACE MATERIALIZED VIEW m AS SELECT * FROM t WHERE id = 3",
            );
            ok(&runtime, "REFRESH MATERIALIZED VIEW m");
            assert_eq!(stored(&runtime, "m"), 1, "{operation}");
            ok(&runtime, "DROP MATERIALIZED VIEW m");
            refused(&runtime, "SELECT * FROM m", "not found");
        }
    });
}

#[test]
fn a_view_altered_by_an_older_version_is_refreshed_again() {
    with_large_stack(|| {
        for (refreshed, write_first) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let directory = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(directory.path().join("views.rdb"));
            {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
                ok(&runtime, "CREATE TABLE t (id INTEGER, note TEXT)");
                ok(&runtime, "INSERT INTO t (id, note) VALUES (1, 'a')");
                ok(&runtime, "CREATE MATERIALIZED VIEW m AS SELECT * FROM t");
                if refreshed {
                    ok(&runtime, "REFRESH MATERIALIZED VIEW m");
                }
                alter_like_an_older_version(&runtime, "m");
                refused(
                    &runtime,
                    "REFRESH MATERIALIZED VIEW m",
                    "that existed first",
                );
                runtime.checkpoint().expect("checkpoint");
            }

            let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen");
            // A large view must not make the start slower, so its rows are
            // read by the first statement that needs to know, and only once.
            let is_unread = || runtime.inner.altered_views.lock().contains("m");
            assert!(is_unread());
            if write_first {
                refused(&runtime, "INSERT INTO m (id) VALUES (9)", "takes no writes");
                assert!(!is_unread());
            }
            ok(&runtime, "INSERT INTO t (id, note) VALUES (2, 'b')");
            ok(&runtime, "REFRESH MATERIALIZED VIEW m");
            assert!(!is_unread());
            assert_eq!(count(&runtime, "m"), 2);
            refuses_writes(&runtime);
            drop(runtime);

            let runtime = RedDBRuntime::with_options(options).expect("open again");
            ok(&runtime, "REFRESH MATERIALIZED VIEW m");
            ok(&runtime, "DROP MATERIALIZED VIEW m");
            refused(&runtime, "SELECT * FROM m", "not found");
        }
    });
}

/// The contract of such a table is the same as the one of an altered view.
#[test]
fn an_altered_table_with_the_name_of_a_view_keeps_its_rows() {
    with_large_stack(|| {
        for case in [
            "table before the view",
            "table without its first rows",
            "table after DROP TABLE",
            "view with rows of its own",
            "table before the view, bulk insert",
            "table after DROP TABLE, bulk insert",
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(directory.path().join("views.rdb"));
            let sql = "CREATE MATERIALIZED VIEW m AS SELECT * FROM source";
            let bulk = case.ends_with("bulk insert");
            // Times of creation are kept in seconds.
            let wait = || std::thread::sleep(std::time::Duration::from_millis(2_100));
            let rows = {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
                ok(&runtime, "INSERT INTO source (id) VALUES (1)");
                if case.starts_with("table before") || case.starts_with("table without") {
                    ok(&runtime, "INSERT INTO m (id) VALUES (10), (11)");
                    if bulk {
                        wait();
                    }
                    persist_descriptor(
                        runtime.db().store().as_ref(),
                        &MaterializedViewDescriptor {
                            name: "m".into(),
                            source_sql: sql.into(),
                            source_collections: vec!["source".into()],
                            refresh_every_ms: None,
                            retention_duration_ms: None,
                            owner: None,
                        },
                    )
                    .expect("definition");
                    if case.starts_with("table without") {
                        ok(&runtime, "DELETE FROM m");
                        ok(&runtime, "INSERT INTO m (id) VALUES (12)");
                    }
                    if bulk {
                        let old = rows_of(&runtime, "m");
                        let old = old.iter().map(|row| row.id).collect::<Vec<_>>();
                        let store = runtime.db().store();
                        store.delete_batch("m", &old).expect("remove old rows");
                        bulk_insert(&runtime, "m");
                    }
                } else {
                    ok(&runtime, sql);
                    ok(&runtime, "REFRESH MATERIALIZED VIEW m");
                    if case.starts_with("table after") {
                        ok(&runtime, "DROP TABLE m");
                    }
                    // Older versions took a write to a view.
                    let view = runtime.inner.views.write().remove("m");
                    assert!(view.is_some());
                    if bulk {
                        wait();
                        bulk_insert(&runtime, "m");
                    } else {
                        ok(&runtime, "INSERT INTO m (id) VALUES (10)");
                    }
                }
                alter_like_an_older_version(&runtime, "m");
                runtime.checkpoint().expect("checkpoint");
                count(&runtime, "m")
            };
            assert!(rows > 0, "{case}");

            for _ in 0..2 {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen");
                refused(
                    &runtime,
                    "REFRESH MATERIALIZED VIEW m",
                    "that existed first",
                );
                assert_eq!(count(&runtime, "m"), rows, "{case}");
            }
            let runtime = RedDBRuntime::with_options(options).expect("open again");
            ok(&runtime, "DROP MATERIALIZED VIEW m");
            assert_eq!(count(&runtime, "m"), rows, "{case}");
            // The way out that the error names.
            ok(&runtime, "DROP TABLE m");
            ok(&runtime, sql);
            ok(&runtime, "REFRESH MATERIALIZED VIEW m");
            ok(&runtime, "REFRESH MATERIALIZED VIEW m");
            assert_eq!(count(&runtime, "m"), 1, "{case}");
        }
    });
}

/// The first refresh after `DROP TABLE` worked, and each later one was refused.
#[test]
fn a_materialized_view_is_refreshed_after_drop_table() {
    let runtime = with_table_t();
    ok(&runtime, "CREATE MATERIALIZED VIEW m AS SELECT * FROM t");
    ok(&runtime, "REFRESH MATERIALIZED VIEW m");
    ok(&runtime, "DROP TABLE m");
    ok(&runtime, "REFRESH MATERIALIZED VIEW m");
    ok(&runtime, "DELETE FROM t WHERE id = 3");
    ok(&runtime, "REFRESH MATERIALIZED VIEW m");
    assert_eq!(count(&runtime, "m"), 2);
}
