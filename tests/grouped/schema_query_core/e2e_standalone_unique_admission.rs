use std::sync::{Arc, Barrier};

use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{exec, in_memory_runtime as rt};

const METHODS: [&str; 3] = ["", " USING BTREE", " USING HASH"];

fn count(runtime: &RedDBRuntime, sql: &str) -> usize {
    exec(runtime, sql).result.records.len()
}

fn seed(runtime: &RedDBRuntime) {
    exec(
        runtime,
        "INSERT INTO unique_probe (id,body) VALUES (1,'existing')",
    );
    exec(
        runtime,
        "CREATE UNIQUE INDEX unique_probe_key ON unique_probe (id) USING HASH",
    );
}

fn assert_original_row(runtime: &RedDBRuntime) {
    let rows = exec(runtime, "SELECT * FROM unique_probe").result.records;
    assert_eq!(rows.len(), 1, "failed/skipped writes must leave no rows");
    assert_eq!(rows[0].get("body"), Some(&Value::text("existing")));
}

fn unique_runtime(using: &str) -> RedDBRuntime {
    let runtime = rt();
    exec(&runtime, "INSERT INTO uq (id,body) VALUES (1,'existing')");
    exec(
        &runtime,
        &format!("CREATE UNIQUE INDEX uq_id ON uq (id){using}"),
    );
    runtime
}

fn composite_runtime(using: &str) -> RedDBRuntime {
    let runtime = rt();
    exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','1')");
    exec(
        &runtime,
        &format!("CREATE UNIQUE INDEX pairs_ab ON pairs (a, b){using}"),
    );
    runtime
}

#[test]
fn standalone_unique_rejects_before_installing_any_batch_row() {
    for insert in [
        "INSERT INTO unique_probe (id,body) VALUES (1,'rejected')",
        "INSERT INTO unique_probe (id,body) VALUES (2,'new'),(1,'rejected')",
        "INSERT INTO unique_probe (id,body) VALUES (2,'new'),(2,'duplicate')",
    ] {
        let runtime = rt();
        seed(&runtime);
        assert!(runtime.execute_query(insert).is_err(), "reject {insert}");
        assert_original_row(&runtime);
    }
}

#[test]
fn standalone_unique_do_nothing_checks_existing_and_proposed_rows() {
    for target in ["", "(id)"] {
        let runtime = rt();
        seed(&runtime);
        assert_eq!(
            exec(&runtime, &format!("INSERT INTO unique_probe (id,body) VALUES (1,'skipped') ON CONFLICT {target} DO NOTHING")).affected_rows,
            0
        );
        assert_original_row(&runtime);
        assert_eq!(
            exec(&runtime, &format!("INSERT INTO unique_probe (id,body) VALUES (1,'skipped'),(2,'first'),(2,'second') ON CONFLICT {target} DO NOTHING")).affected_rows,
            1
        );
        let rows = exec(&runtime, "SELECT * FROM unique_probe WHERE id=2")
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("body"), Some(&Value::text("first")));
    }
}

#[test]
fn standalone_unique_failed_insert_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("unique.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        seed(&runtime);
        assert!(runtime
            .execute_query("INSERT INTO unique_probe (id,body) VALUES (1,'rejected')")
            .is_err());
        assert_original_row(&runtime);
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert_original_row(&runtime);
    assert_eq!(
        exec(
            &runtime,
            "INSERT INTO unique_probe (id,body) VALUES (1,'skipped') ON CONFLICT DO NOTHING"
        )
        .affected_rows,
        0
    );
    assert_original_row(&runtime);
}

#[test]
fn standalone_unique_serializes_plain_and_conflict_inserts() {
    let runtime = Arc::new(rt());
    seed(&runtime);
    for key in 2..18 {
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = [false, true]
            .into_iter()
            .enumerate()
            .map(|(w, skip)| {
                let (runtime, barrier) = (Arc::clone(&runtime), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    set_current_connection_id(2_292_000 + w as u64);
                    barrier.wait();
                    let suffix = if skip { " ON CONFLICT DO NOTHING" } else { "" };
                    let res = runtime.execute_query(&format!(
                        "INSERT INTO unique_probe (id,body) VALUES ({key},'writer{w}'){suffix}"
                    ));
                    clear_current_connection_id();
                    res.map(|r| r.affected_rows)
                })
            })
            .collect();
        let results: Vec<_> = workers
            .into_iter()
            .map(|w| w.join().expect("join"))
            .collect();
        assert_eq!(
            results.iter().filter_map(|r| r.as_ref().ok()).sum::<u64>(),
            1
        );
        assert_eq!(
            count(
                &runtime,
                &format!("SELECT * FROM unique_probe WHERE id={key}")
            ),
            1
        );
        assert_eq!(count(&runtime, "SELECT * FROM unique_probe"), key as usize);
    }
}

#[test]
fn standalone_unique_target_coexists_with_table_constraints() {
    let runtime = rt();
    exec(
        &runtime,
        "CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT)",
    );
    exec(&runtime, "INSERT INTO accounts (id,email) VALUES (1,'one')");
    exec(
        &runtime,
        "CREATE UNIQUE INDEX account_email ON accounts (email) USING HASH",
    );
    assert_eq!(
        exec(
            &runtime,
            "INSERT INTO accounts (id,email) VALUES (2,'one') ON CONFLICT (email) DO NOTHING"
        )
        .affected_rows,
        0
    );
    assert!(runtime
        .execute_query(
            "INSERT INTO accounts (id,email) VALUES (1,'two') ON CONFLICT (email) DO NOTHING"
        )
        .is_err());
    assert_eq!(exec(&runtime, "INSERT INTO accounts (id,email) VALUES (2,'two'),(3,'two') ON CONFLICT (email) DO NOTHING").affected_rows, 1);
    assert_eq!(count(&runtime, "SELECT * FROM accounts"), 2);
}

#[test]
fn standalone_unique_columnar_admission_rejects_before_bulk_install() {
    use reddb::application::RuntimeEntityPort;
    let runtime = rt();
    seed(&runtime);
    let cols = Arc::new(vec!["id".to_string(), "body".to_string()]);
    let rows = vec![
        vec![Value::Integer(2), Value::text("new")],
        vec![Value::Integer(1), Value::text("duplicate")],
    ];
    assert!(runtime
        .create_rows_batch_columnar("unique_probe".to_string(), cols, rows)
        .is_err());
    assert_original_row(&runtime);
}

#[test]
fn standalone_unique_admission_uses_physical_key_encoding() {
    let runtime = rt();
    seed(&runtime);
    assert_eq!(
        runtime
            .execute_query_with_params(
                "INSERT INTO unique_probe (id,body) VALUES ($1,'skipped') ON CONFLICT DO NOTHING",
                &[Value::UnsignedInteger(1)],
            )
            .expect("signed/unsigned share HASH encoding")
            .affected_rows,
        0
    );
    assert_original_row(&runtime);
    exec(
        &runtime,
        "INSERT INTO unique_probe (id,body) VALUES (NULL,'null')",
    );
    assert_eq!(
        exec(
            &runtime,
            "INSERT INTO unique_probe (id,body) VALUES (NULL,'second') ON CONFLICT DO NOTHING"
        )
        .affected_rows,
        1
    );
    assert_eq!(count(&runtime, "SELECT * FROM unique_probe"), 3);
}

#[test]
fn standalone_unique_reclaims_aborted_index_entries() {
    set_current_connection_id(2_292_010);
    let runtime = rt();
    seed(&runtime);
    exec(&runtime, "BEGIN");
    exec(
        &runtime,
        "INSERT INTO unique_probe (id,body) VALUES (2,'aborted')",
    );
    exec(&runtime, "ROLLBACK");
    exec(
        &runtime,
        "INSERT INTO unique_probe (id,body) VALUES (2,'replacement')",
    );
    let rows = exec(&runtime, "SELECT * FROM unique_probe WHERE id=2")
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("body"), Some(&Value::text("replacement")));
    clear_current_connection_id();
}

#[test]
fn standalone_unique_rejects_another_active_writer_without_partial_install() {
    let runtime = rt();
    seed(&runtime);
    set_current_connection_id(2_292_020);
    exec(&runtime, "BEGIN");
    exec(
        &runtime,
        "INSERT INTO unique_probe (id,body) VALUES (2,'pending')",
    );
    set_current_connection_id(2_292_021);
    let err = runtime
        .execute_query(
            "INSERT INTO unique_probe (id,body) VALUES (2,'competitor') ON CONFLICT DO NOTHING",
        )
        .expect_err("active writer reserves key");
    assert!(err.to_string().contains("serialization conflict"));
    set_current_connection_id(2_292_020);
    exec(&runtime, "ROLLBACK");
    set_current_connection_id(2_292_021);
    assert_original_row(&runtime);
    exec(
        &runtime,
        "INSERT INTO unique_probe (id,body) VALUES (2,'replacement')",
    );
    clear_current_connection_id();
}

#[test]
fn standalone_unique_do_update_targets_existing_row() {
    let runtime = rt();
    seed(&runtime);
    assert_eq!(
        exec(&runtime, "INSERT INTO unique_probe (id,body) VALUES (1,'updated') ON CONFLICT (id) DO UPDATE SET body=EXCLUDED.body").affected_rows,
        1
    );
    let rows = exec(&runtime, "SELECT * FROM unique_probe").result.records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("body"), Some(&Value::text("updated")));
}

#[test]
fn composite_unique_hash_keys_on_every_column() {
    let runtime = composite_runtime(" USING HASH");
    exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','2')");
    exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('y','1')");
    assert!(runtime
        .execute_query("INSERT INTO pairs (a,b) VALUES ('x','1')")
        .is_err());
    assert!(runtime
        .execute_query("INSERT INTO pairs (a,b) VALUES ('z','9'),('z','9')")
        .is_err());
    assert_eq!(count(&runtime, "SELECT * FROM pairs"), 3);
}

#[test]
fn composite_unique_hash_never_conflicts_on_null() {
    let runtime = composite_runtime(" USING HASH");
    for _ in 0..2 {
        exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('n', NULL)");
    }
}

#[test]
fn composite_unique_hash_follows_updates_and_deletes() {
    let runtime = composite_runtime(" USING HASH");
    exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','2')");
    exec(
        &runtime,
        "UPDATE pairs SET b = '3' WHERE a = 'x' AND b = '2'",
    );
    exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','2')");
    assert!(runtime
        .execute_query("INSERT INTO pairs (a,b) VALUES ('x','3')")
        .is_err());
    exec(&runtime, "DELETE FROM pairs WHERE a = 'x' AND b = '3'");
    exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','3')");
}

#[test]
fn creating_a_composite_unique_hash_index_checks_existing_tuples() {
    let runtime = rt();
    for row in ["('x','1')", "('x','2')", "('x','1')"] {
        exec(&runtime, &format!("INSERT INTO pairs (a,b) VALUES {row}"));
    }
    assert!(runtime
        .execute_query("CREATE UNIQUE INDEX pairs_ab ON pairs (a, b) USING HASH")
        .is_err());

    let ok = rt();
    for row in ["('x','1')", "('x','2')"] {
        exec(&ok, &format!("INSERT INTO pairs (a,b) VALUES {row}"));
    }
    exec(
        &ok,
        "CREATE UNIQUE INDEX pairs_ab ON pairs (a, b) USING HASH",
    );
}

#[test]
fn unique_index_rejects_duplicate_inserts_for_every_method() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        for insert in [
            "INSERT INTO uq (id,body) VALUES (1,'dup')",
            "INSERT INTO uq (id,body) VALUES (2,'new'),(1,'dup')",
            "INSERT INTO uq (id,body) VALUES (3,'a'),(3,'b')",
        ] {
            assert!(
                runtime.execute_query(insert).is_err(),
                "[{using}] reject {insert}"
            );
        }
        assert_eq!(count(&runtime, "SELECT * FROM uq"), 1, "[{using}]");
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (2,'ok')");
        assert_eq!(
            exec(
                &runtime,
                "INSERT INTO uq (id,body) VALUES (2,'skip') ON CONFLICT DO NOTHING"
            )
            .affected_rows,
            0,
            "[{using}]"
        );
    }
}

#[test]
fn unique_index_treats_nulls_as_distinct_for_every_method() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        for body in ["n1", "n2"] {
            exec(
                &runtime,
                &format!("INSERT INTO uq (id,body) VALUES (NULL,'{body}')"),
            );
        }
        exec(
            &runtime,
            "INSERT INTO uq (id,body) VALUES (NULL,'n3'),(NULL,'n4')",
        );
        exec(&runtime, "UPDATE uq SET id = NULL WHERE id = 1");
        assert_eq!(count(&runtime, "SELECT * FROM uq"), 5, "[{using}]");
    }
}

#[test]
fn unique_index_rejects_an_update_onto_an_existing_key() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (2,'second')");
        assert!(
            runtime
                .execute_query("UPDATE uq SET id = 1 WHERE id = 2")
                .is_err(),
            "[{using}]"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 1"),
            1,
            "[{using}]"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 2"),
            1,
            "[{using}]"
        );
        assert_eq!(count(&runtime, "SELECT * FROM uq"), 2, "[{using}]");

        exec(&runtime, "UPDATE uq SET body = 'changed' WHERE id = 2");
        exec(&runtime, "UPDATE uq SET id = 2 WHERE id = 2");
        exec(&runtime, "UPDATE uq SET id = 5 WHERE id = 2");
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (2,'reuse')");
        assert!(
            runtime
                .execute_query("INSERT INTO uq (id,body) VALUES (5,'dup')")
                .is_err(),
            "[{using}]"
        );
    }
}

#[test]
fn unique_index_rejects_a_statement_that_collides_with_itself() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (2,'second')");
        assert!(
            runtime.execute_query("UPDATE uq SET id = 9").is_err(),
            "[{using}]"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 9"),
            0,
            "[{using}]"
        );
        assert_eq!(count(&runtime, "SELECT * FROM uq"), 2, "[{using}]");
    }
}

#[test]
fn unique_index_follows_deletes_for_every_method() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        exec(&runtime, "DELETE FROM uq WHERE id = 1");
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (1,'again')");
    }
}

#[test]
fn composite_unique_index_keys_on_every_column_for_every_method() {
    for using in METHODS {
        let runtime = composite_runtime(using);
        exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','2')");
        exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('y','1')");
        assert!(
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('x','1')")
                .is_err(),
            "[{using}]"
        );
        assert!(
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('z','9'),('z','9')")
                .is_err(),
            "[{using}]"
        );
        for _ in 0..2 {
            exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('n', NULL)");
        }
        assert_eq!(count(&runtime, "SELECT * FROM pairs"), 5, "[{using}]");
    }
}

#[test]
fn composite_unique_index_follows_updates_and_deletes_for_every_method() {
    for using in METHODS {
        let runtime = composite_runtime(using);
        exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','2')");
        assert!(
            runtime
                .execute_query("UPDATE pairs SET b = '1' WHERE a = 'x' AND b = '2'")
                .is_err(),
            "[{using}]"
        );
        exec(
            &runtime,
            "UPDATE pairs SET b = '3' WHERE a = 'x' AND b = '2'",
        );
        exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','2')");
        assert!(
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('x','3')")
                .is_err(),
            "[{using}]"
        );
        exec(&runtime, "DELETE FROM pairs WHERE a = 'x' AND b = '3'");
        exec(&runtime, "INSERT INTO pairs (a,b) VALUES ('x','3')");
    }
}

#[test]
fn creating_a_unique_index_checks_existing_rows_for_every_method() {
    for columns in ["id", "id, grp"] {
        for using in METHODS {
            let runtime = rt();
            for row in ["(1,'g','a')", "(2,'g','b')", "(1,'g','c')"] {
                exec(
                    &runtime,
                    &format!("INSERT INTO dups (id,grp,body) VALUES {row}"),
                );
            }
            assert!(runtime
                .execute_query(&format!(
                    "CREATE UNIQUE INDEX dups_key ON dups ({columns}){using}"
                ))
                .is_err());
            exec(
                &runtime,
                "INSERT INTO dups (id,grp,body) VALUES (1,'g','d')",
            );
        }
    }
}

#[test]
fn creating_a_unique_index_ignores_dead_row_versions_for_every_method() {
    for using in METHODS {
        let runtime = rt();
        exec(&runtime, "INSERT INTO versions (id,body) VALUES (1,'v1')");
        for body in ["v2", "v3"] {
            exec(
                &runtime,
                &format!("UPDATE versions SET body = '{body}' WHERE id = 1"),
            );
        }
        exec(&runtime, "DELETE FROM versions WHERE id = 1");
        exec(&runtime, "INSERT INTO versions (id,body) VALUES (1,'live')");
        exec(
            &runtime,
            &format!("CREATE UNIQUE INDEX versions_id ON versions (id){using}"),
        );
        assert!(runtime
            .execute_query("INSERT INTO versions (id,body) VALUES (1,'dup')")
            .is_err());
    }
}

#[test]
fn unique_index_is_dropped_and_recreated_cleanly() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        exec(&runtime, "DROP INDEX uq_id ON uq");
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (1,'dup')");
        exec(&runtime, "DELETE FROM uq WHERE body = 'dup'");
        exec(
            &runtime,
            &format!("CREATE UNIQUE INDEX uq_id ON uq (id){using}"),
        );
        assert!(
            runtime
                .execute_query("INSERT INTO uq (id,body) VALUES (1,'dup')")
                .is_err(),
            "[{using}]"
        );
    }
}

#[test]
fn unique_index_survives_reopen_for_every_method() {
    for columns in ["id", "id, grp"] {
        for using in ["", " USING BTREE"] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("unique.rdb");
            {
                let runtime =
                    RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
                exec(
                    &runtime,
                    "INSERT INTO keep (id,grp,body) VALUES (1,'g','existing')",
                );
                exec(
                    &runtime,
                    &format!("CREATE UNIQUE INDEX keep_key ON keep ({columns}){using}"),
                );
            }
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
            assert!(runtime
                .execute_query("INSERT INTO keep (id,grp,body) VALUES (1,'g','dup')")
                .is_err());
            exec(
                &runtime,
                "INSERT INTO keep (id,grp,body) VALUES (2,'g','new')",
            );
            assert_eq!(count(&runtime, "SELECT * FROM keep"), 2);
        }
    }
}

#[test]
fn unique_btree_serializes_concurrent_inserts() {
    let runtime = Arc::new(unique_runtime(" USING BTREE"));
    for key in 2..18 {
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = (0..2)
            .map(|w| {
                let (runtime, barrier) = (Arc::clone(&runtime), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    set_current_connection_id(2_374_000 + w as u64);
                    barrier.wait();
                    let ok = runtime
                        .execute_query(&format!(
                            "INSERT INTO uq (id,body) VALUES ({key},'writer{w}')"
                        ))
                        .is_ok();
                    clear_current_connection_id();
                    ok
                })
            })
            .collect();
        let winners = workers
            .into_iter()
            .map(|w| w.join().expect("join"))
            .filter(|&won| won);
        assert_eq!(winners.count(), 1, "key {key}");
        assert_eq!(
            count(&runtime, &format!("SELECT * FROM uq WHERE id = {key}")),
            1
        );
    }
}

#[test]
fn unique_index_rejects_self_referencing_updates_onto_an_existing_key() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        exec(&runtime, "INSERT INTO uq (id,body) VALUES (2,'second')");
        assert!(
            runtime
                .execute_query("UPDATE uq SET id = id + 1 WHERE id = 1")
                .is_err(),
            "[{using}]"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 1"),
            1,
            "[{using}]"
        );
        assert!(
            runtime
                .execute_query("UPDATE uq SET id = id * 0 + 9")
                .is_err(),
            "[{using}]"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 9"),
            0,
            "[{using}]"
        );
        exec(&runtime, "UPDATE uq SET id = id + 10 WHERE id = 1");
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 11"),
            1,
            "[{using}]"
        );
    }
}

#[test]
fn unique_index_rejects_a_patch_by_id_onto_an_existing_key() {
    use reddb::application::{
        CreateRowInput, PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
    };
    for using in METHODS {
        let runtime = rt();
        let entity = reddb::EntityUseCases::new(&runtime);
        let ids: Vec<_> = [1, 2]
            .into_iter()
            .map(|key| {
                entity
                    .create_row(CreateRowInput {
                        collection: "patched".into(),
                        fields: vec![
                            ("id".into(), Value::Integer(key)),
                            ("body".into(), Value::text("row")),
                        ],
                        metadata: vec![],
                        node_links: vec![],
                        vector_links: vec![],
                    })
                    .expect("create row")
                    .id
            })
            .collect();
        exec(
            &runtime,
            &format!("CREATE UNIQUE INDEX patched_id ON patched (id){using}"),
        );
        let set_id = |id, value| {
            entity.patch(PatchEntityInput {
                collection: "patched".into(),
                id,
                payload: reddb::json::Value::Object(Default::default()),
                operations: vec![PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec!["fields".into(), "id".into()],
                    value: Some(reddb::json::Value::Number(value)),
                }],
            })
        };
        assert!(set_id(ids[1], 1.0).is_err(), "[{using}]");
        assert_eq!(
            count(&runtime, "SELECT * FROM patched WHERE id = 1"),
            1,
            "[{using}]"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM patched WHERE id = 2"),
            1,
            "[{using}]"
        );
        set_id(ids[1], 3.0).unwrap_or_else(|e| panic!("[{using}] free key: {e:?}"));
        assert_eq!(
            count(&runtime, "SELECT * FROM patched WHERE id = 3"),
            1,
            "[{using}]"
        );
    }
}
