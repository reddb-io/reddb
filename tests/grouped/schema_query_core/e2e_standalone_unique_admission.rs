use crate::runtime_ext::RuntimeTestExt;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use std::sync::{Arc, Barrier};

fn seed(runtime: &RedDBRuntime) {
    runtime.exec("INSERT INTO unique_probe (id,body) VALUES (1,'existing')");
    runtime.exec("CREATE UNIQUE INDEX unique_probe_key ON unique_probe (id) USING HASH");
}

fn assert_original_row(runtime: &RedDBRuntime) {
    let rows = runtime.exec("SELECT * FROM unique_probe").result.records;
    assert_eq!(rows.len(), 1, "failed/skipped writes must leave no rows");
    assert_eq!(
        rows[0].get("body"),
        Some(&reddb_types::Value::text("existing"))
    );
}

#[test]
fn standalone_unique_rejects_before_installing_any_batch_row() {
    for insert in [
        "INSERT INTO unique_probe (id,body) VALUES (1,'rejected')",
        "INSERT INTO unique_probe (id,body) VALUES (2,'new'),(1,'rejected')",
        "INSERT INTO unique_probe (id,body) VALUES (2,'new'),(2,'duplicate')",
    ] {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        seed(&runtime);
        assert!(runtime.execute_query(insert).is_err(), "reject {insert}");
        assert_original_row(&runtime);
    }
}

#[test]
fn standalone_unique_do_nothing_checks_existing_and_proposed_rows() {
    for target in ["", "(id)"] {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        seed(&runtime);
        let skipped = runtime
            .exec(&format!(
                "INSERT INTO unique_probe (id,body) VALUES (1,'skipped') ON CONFLICT {target} DO NOTHING"
            ));
        assert_eq!(skipped.affected_rows, 0);
        assert_original_row(&runtime);
        let inserted = runtime.exec(&format!(
            "INSERT INTO unique_probe (id,body) VALUES (1,'skipped'),(2,'first'),(2,'second') ON CONFLICT {target} DO NOTHING"
        ));
        assert_eq!(inserted.affected_rows, 1);
        let rows = runtime
            .exec("SELECT * FROM unique_probe WHERE id=2")
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].get("body"),
            Some(&reddb_types::Value::text("first"))
        );
    }
}

#[test]
fn standalone_unique_failed_insert_survives_reopen() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("unique.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        seed(&runtime);
        assert!(runtime
            .execute_query("INSERT INTO unique_probe (id,body) VALUES (1,'rejected')")
            .is_err());
        assert_original_row(&runtime);
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
        .expect("reopen after rejected write");
    assert_original_row(&runtime);
    assert_eq!(
        runtime
            .exec("INSERT INTO unique_probe (id,body) VALUES (1,'skipped') ON CONFLICT DO NOTHING")
            .affected_rows,
        0
    );
    assert_original_row(&runtime);
}

#[test]
fn standalone_unique_serializes_plain_and_conflict_inserts() {
    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    seed(&runtime);
    for key in 2..18 {
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = [false, true]
            .into_iter()
            .enumerate()
            .map(|(worker, skip)| {
                let runtime = Arc::clone(&runtime);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    set_current_connection_id(2_292_000 + worker as u64);
                    barrier.wait();
                    let suffix = if skip { " ON CONFLICT DO NOTHING" } else { "" };
                    let result = runtime.execute_query(&format!(
                    "INSERT INTO unique_probe (id,body) VALUES ({key},'writer{worker}'){suffix}"
                ));
                    clear_current_connection_id();
                    result.map(|result| result.affected_rows)
                })
            })
            .collect();
        let results: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().expect("writer finishes"))
            .collect();
        assert_eq!(
            results
                .iter()
                .filter_map(|result| result.as_ref().ok())
                .sum::<u64>(),
            1
        );
        let rows = runtime
            .exec(&format!("SELECT * FROM unique_probe WHERE id={key}"))
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            runtime
                .exec("SELECT * FROM unique_probe")
                .result
                .records
                .len(),
            key as usize
        );
    }
}

#[test]
fn standalone_unique_target_coexists_with_table_constraints() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime.exec("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT)");
    runtime.exec("INSERT INTO accounts (id,email) VALUES (1,'one')");
    runtime.exec("CREATE UNIQUE INDEX account_email ON accounts (email) USING HASH");
    assert_eq!(
        runtime
            .exec("INSERT INTO accounts (id,email) VALUES (2,'one') ON CONFLICT (email) DO NOTHING")
            .affected_rows,
        0
    );
    assert!(runtime
        .execute_query(
            "INSERT INTO accounts (id,email) VALUES (1,'two') ON CONFLICT (email) DO NOTHING"
        )
        .is_err());
    assert_eq!(runtime.exec("INSERT INTO accounts (id,email) VALUES (2,'two'),(3,'two') ON CONFLICT (email) DO NOTHING").affected_rows, 1);
    assert_eq!(
        runtime.exec("SELECT * FROM accounts").result.records.len(),
        2
    );
}

#[test]
fn standalone_unique_columnar_admission_rejects_before_bulk_install() {
    use reddb::application::RuntimeEntityPort;
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    seed(&runtime);
    let columns = Arc::new(vec!["id".to_string(), "body".to_string()]);
    let rows = vec![
        vec![
            reddb_types::Value::Integer(2),
            reddb_types::Value::text("new"),
        ],
        vec![
            reddb_types::Value::Integer(1),
            reddb_types::Value::text("duplicate"),
        ],
    ];
    assert!(runtime
        .create_rows_batch_columnar("unique_probe".to_string(), columns, rows)
        .is_err());
    assert_original_row(&runtime);
}

#[test]
fn standalone_unique_admission_uses_physical_key_encoding() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    seed(&runtime);
    assert_eq!(
        runtime
            .execute_query_with_params(
                "INSERT INTO unique_probe (id,body) VALUES ($1,'skipped') ON CONFLICT DO NOTHING",
                &[reddb_types::Value::UnsignedInteger(1)],
            )
            .expect("signed and unsigned share the existing HASH encoding")
            .affected_rows,
        0
    );
    assert_original_row(&runtime);
    runtime.exec("INSERT INTO unique_probe (id,body) VALUES (NULL,'null')");
    assert_eq!(
        runtime
            .exec(
                "INSERT INTO unique_probe (id,body) VALUES (NULL,'second') ON CONFLICT DO NOTHING"
            )
            .affected_rows,
        1
    );
    assert_eq!(
        runtime
            .exec("SELECT * FROM unique_probe")
            .result
            .records
            .len(),
        3
    );
}

#[test]
fn standalone_unique_reclaims_aborted_index_entries() {
    set_current_connection_id(2_292_010);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    seed(&runtime);
    runtime.exec("BEGIN");
    runtime.exec("INSERT INTO unique_probe (id,body) VALUES (2,'aborted')");
    runtime.exec("ROLLBACK");
    runtime.exec("INSERT INTO unique_probe (id,body) VALUES (2,'replacement')");
    let rows = runtime
        .exec("SELECT * FROM unique_probe WHERE id=2")
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("body"),
        Some(&reddb_types::Value::text("replacement"))
    );
    clear_current_connection_id();
}

#[test]
fn standalone_unique_rejects_another_active_writer_without_partial_install() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    seed(&runtime);
    set_current_connection_id(2_292_020);
    runtime.exec("BEGIN");
    runtime.exec("INSERT INTO unique_probe (id,body) VALUES (2,'pending')");
    set_current_connection_id(2_292_021);
    let error = runtime
        .execute_query(
            "INSERT INTO unique_probe (id,body) VALUES (2,'competitor') ON CONFLICT DO NOTHING",
        )
        .expect_err("active writer reserves its key");
    assert!(error.to_string().contains("serialization conflict"));
    set_current_connection_id(2_292_020);
    runtime.exec("ROLLBACK");
    set_current_connection_id(2_292_021);
    assert_original_row(&runtime);
    runtime.exec("INSERT INTO unique_probe (id,body) VALUES (2,'replacement')");
    clear_current_connection_id();
}

#[test]
fn standalone_unique_do_update_targets_existing_row() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    seed(&runtime);
    assert_eq!(runtime.exec("INSERT INTO unique_probe (id,body) VALUES (1,'updated') ON CONFLICT (id) DO UPDATE SET body=EXCLUDED.body").affected_rows, 1);
    let rows = runtime.exec("SELECT * FROM unique_probe").result.records;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("body"),
        Some(&reddb_types::Value::text("updated"))
    );
}

fn composite_runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','1')");
    runtime.exec("CREATE UNIQUE INDEX pairs_ab ON pairs (a, b) USING HASH");
    runtime
}

#[test]
fn composite_unique_hash_keys_on_every_column() {
    let runtime = composite_runtime();
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','2')");
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('y','1')");
    assert!(runtime
        .execute_query("INSERT INTO pairs (a,b) VALUES ('x','1')")
        .is_err());
    assert!(runtime
        .execute_query("INSERT INTO pairs (a,b) VALUES ('z','9'),('z','9')")
        .is_err());
    let rows = runtime.exec("SELECT * FROM pairs").result.records.len();
    assert_eq!(rows, 3, "rejected writes must leave no rows");
}

#[test]
fn composite_unique_hash_never_conflicts_on_null() {
    let runtime = composite_runtime();
    for _ in 0..2 {
        runtime.exec("INSERT INTO pairs (a,b) VALUES ('n', NULL)");
    }
}

#[test]
fn composite_unique_hash_follows_updates_and_deletes() {
    let runtime = composite_runtime();
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','2')");
    runtime.exec("UPDATE pairs SET b = '3' WHERE a = 'x' AND b = '2'");
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','2')");
    assert!(runtime
        .execute_query("INSERT INTO pairs (a,b) VALUES ('x','3')")
        .is_err());
    runtime.exec("DELETE FROM pairs WHERE a = 'x' AND b = '3'");
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','3')");
}

#[test]
fn creating_a_composite_unique_hash_index_checks_existing_tuples() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for row in ["('x','1')", "('x','2')", "('x','1')"] {
        runtime.exec(&format!("INSERT INTO pairs (a,b) VALUES {row}"));
    }
    assert!(
        runtime
            .execute_query("CREATE UNIQUE INDEX pairs_ab ON pairs (a, b) USING HASH")
            .is_err(),
        "(x,1) exists twice"
    );
    let ok = RedDBRuntime::in_memory().expect("runtime");
    for row in ["('x','1')", "('x','2')"] {
        ok.exec(&format!("INSERT INTO pairs (a,b) VALUES {row}"));
    }
    ok.exec("CREATE UNIQUE INDEX pairs_ab ON pairs (a, b) USING HASH");
}

const METHODS: [&str; 3] = ["", " USING BTREE", " USING HASH"];

fn count(runtime: &RedDBRuntime, sql: &str) -> usize {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .len()
}

fn unique_runtime(using: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime.exec("INSERT INTO uq (id,body) VALUES (1,'existing')");
    runtime.exec(&format!("CREATE UNIQUE INDEX uq_id ON uq (id){using}"));
    runtime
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
                "[{using}] must reject {insert}"
            );
        }
        assert_eq!(count(&runtime, "SELECT * FROM uq"), 1, "[{using}]");
        runtime.exec("INSERT INTO uq (id,body) VALUES (2,'ok')");
        assert_eq!(
            runtime
                .exec("INSERT INTO uq (id,body) VALUES (2,'skip') ON CONFLICT DO NOTHING")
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
            runtime
                .execute_query(&format!("INSERT INTO uq (id,body) VALUES (NULL,'{body}')"))
                .unwrap_or_else(|error| panic!("[{using}] NULL is distinct: {error}"));
        }
        runtime
            .execute_query("INSERT INTO uq (id,body) VALUES (NULL,'n3'),(NULL,'n4')")
            .unwrap_or_else(|error| panic!("[{using}] NULL batch: {error}"));
        runtime
            .execute_query("UPDATE uq SET id = NULL WHERE id = 1")
            .unwrap_or_else(|error| panic!("[{using}] update to NULL: {error}"));
        assert_eq!(count(&runtime, "SELECT * FROM uq"), 5, "[{using}]");
    }
}

#[test]
fn unique_index_rejects_an_update_onto_an_existing_key() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        runtime.exec("INSERT INTO uq (id,body) VALUES (2,'second')");
        assert!(
            runtime
                .execute_query("UPDATE uq SET id = 1 WHERE id = 2")
                .is_err(),
            "[{using}] id 1 is taken"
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
        runtime.exec("UPDATE uq SET body = 'changed' WHERE id = 2");
        runtime.exec("UPDATE uq SET id = 2 WHERE id = 2");
        runtime.exec("UPDATE uq SET id = 5 WHERE id = 2");
        runtime.exec("INSERT INTO uq (id,body) VALUES (2,'reuse')");
        assert!(
            runtime
                .execute_query("INSERT INTO uq (id,body) VALUES (5,'dup')")
                .is_err(),
            "[{using}] the update claimed key 5"
        );
    }
}

#[test]
fn unique_index_rejects_a_statement_that_collides_with_itself() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        runtime.exec("INSERT INTO uq (id,body) VALUES (2,'second')");
        assert!(
            runtime.execute_query("UPDATE uq SET id = 9").is_err(),
            "[{using}] two rows cannot both become 9"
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
        runtime.exec("DELETE FROM uq WHERE id = 1");
        runtime
            .execute_query("INSERT INTO uq (id,body) VALUES (1,'again')")
            .unwrap_or_else(|error| panic!("[{using}] the delete released the key: {error}"));
    }
}

fn composite_unique_runtime(using: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','1')");
    runtime.exec(&format!(
        "CREATE UNIQUE INDEX pairs_ab ON pairs (a, b){using}"
    ));
    runtime
}

#[test]
fn composite_unique_index_keys_on_every_column_for_every_method() {
    for using in ["", " USING BTREE", " USING HASH"] {
        let runtime = composite_unique_runtime(using);
        runtime
            .execute_query("INSERT INTO pairs (a,b) VALUES ('x','2')")
            .unwrap_or_else(|error| panic!("[{using}] (x,2) differs from (x,1): {error}"));
        runtime
            .execute_query("INSERT INTO pairs (a,b) VALUES ('y','1')")
            .unwrap_or_else(|error| panic!("[{using}] (y,1) differs from (x,1): {error}"));
        assert!(
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('x','1')")
                .is_err(),
            "[{using}] (x,1) twice"
        );
        assert!(
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('z','9'),('z','9')")
                .is_err(),
            "[{using}] (z,9) twice in one statement"
        );
        for _ in 0..2 {
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('n', NULL)")
                .unwrap_or_else(|error| panic!("[{using}] NULL never conflicts: {error}"));
        }
        assert_eq!(count(&runtime, "SELECT * FROM pairs"), 5, "[{using}]");
    }
}

#[test]
fn composite_unique_index_follows_updates_and_deletes_for_every_method() {
    for using in ["", " USING BTREE", " USING HASH"] {
        let runtime = composite_unique_runtime(using);
        runtime.exec("INSERT INTO pairs (a,b) VALUES ('x','2')");
        assert!(
            runtime
                .execute_query("UPDATE pairs SET b = '1' WHERE a = 'x' AND b = '2'")
                .is_err(),
            "[{using}] (x,1) is taken"
        );
        runtime.exec("UPDATE pairs SET b = '3' WHERE a = 'x' AND b = '2'");
        runtime
            .execute_query("INSERT INTO pairs (a,b) VALUES ('x','2')")
            .unwrap_or_else(|error| panic!("[{using}] the update released (x,2): {error}"));
        assert!(
            runtime
                .execute_query("INSERT INTO pairs (a,b) VALUES ('x','3')")
                .is_err(),
            "[{using}] the update claimed (x,3)"
        );
        runtime.exec("DELETE FROM pairs WHERE a = 'x' AND b = '3'");
        runtime
            .execute_query("INSERT INTO pairs (a,b) VALUES ('x','3')")
            .unwrap_or_else(|error| panic!("[{using}] the delete released (x,3): {error}"));
    }
}

#[test]
fn creating_a_unique_index_checks_existing_rows_for_every_method() {
    for (using, columns) in [
        ("", "id"),
        (" USING BTREE", "id"),
        (" USING HASH", "id"),
        ("", "id, grp"),
        (" USING BTREE", "id, grp"),
        (" USING HASH", "id, grp"),
    ] {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for row in ["(1,'g','a')", "(2,'g','b')", "(1,'g','c')"] {
            runtime.exec(&format!("INSERT INTO dups (id,grp,body) VALUES {row}"));
        }
        assert!(
            runtime
                .execute_query(&format!(
                    "CREATE UNIQUE INDEX dups_key ON dups ({columns}){using}"
                ))
                .is_err(),
            "[{using}] ({columns}) 1 exists twice"
        );
        runtime
            .execute_query("INSERT INTO dups (id,grp,body) VALUES (1,'g','d')")
            .unwrap_or_else(|error| panic!("[{using}] ({columns}) no index was left: {error}"));
    }
}

#[test]
fn creating_a_unique_index_ignores_dead_row_versions_for_every_method() {
    for using in METHODS {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime.exec("INSERT INTO versions (id,body) VALUES (1,'v1')");
        for body in ["v2", "v3"] {
            runtime.exec(&format!("UPDATE versions SET body = '{body}' WHERE id = 1"));
        }
        runtime.exec("DELETE FROM versions WHERE id = 1");
        runtime.exec("INSERT INTO versions (id,body) VALUES (1,'live')");
        runtime
            .execute_query(&format!(
                "CREATE UNIQUE INDEX versions_id ON versions (id){using}"
            ))
            .unwrap_or_else(|error| panic!("[{using}] dead versions are not duplicates: {error}"));
        assert!(runtime
            .execute_query("INSERT INTO versions (id,body) VALUES (1,'dup')")
            .is_err());
    }
}

#[test]
fn unique_index_is_dropped_and_recreated_cleanly() {
    for using in METHODS {
        let runtime = unique_runtime(using);
        runtime.exec("DROP INDEX uq_id ON uq");
        runtime
            .execute_query("INSERT INTO uq (id,body) VALUES (1,'dup')")
            .unwrap_or_else(|error| panic!("[{using}] a dropped index enforces nothing: {error}"));
        runtime.exec("DELETE FROM uq WHERE body = 'dup'");
        runtime
            .execute_query(&format!("CREATE UNIQUE INDEX uq_id ON uq (id){using}"))
            .unwrap_or_else(|error| panic!("[{using}] recreate under the same name: {error}"));
        assert!(
            runtime
                .execute_query("INSERT INTO uq (id,body) VALUES (1,'dup')")
                .is_err(),
            "[{using}] the recreated index enforces again"
        );
    }
}

#[test]
fn unique_index_survives_reopen_for_every_method() {
    for (using, columns) in [
        ("", "id"),
        (" USING BTREE", "id"),
        ("", "id, grp"),
        (" USING BTREE", "id, grp"),
    ] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("unique.rdb");
        {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
            runtime.exec("INSERT INTO keep (id,grp,body) VALUES (1,'g','existing')");
            runtime.exec(&format!(
                "CREATE UNIQUE INDEX keep_key ON keep ({columns}){using}"
            ));
        }
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
        assert!(
            runtime
                .execute_query("INSERT INTO keep (id,grp,body) VALUES (1,'g','dup')")
                .is_err(),
            "[{using}] ({columns}) the rebuilt index still enforces"
        );
        runtime.exec("INSERT INTO keep (id,grp,body) VALUES (2,'g','new')");
        assert_eq!(count(&runtime, "SELECT * FROM keep"), 2);
    }
}

#[test]
fn unique_btree_serializes_concurrent_inserts() {
    let runtime = Arc::new(unique_runtime(" USING BTREE"));
    for key in 2..18 {
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = (0..2)
            .map(|worker| {
                let runtime = Arc::clone(&runtime);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    set_current_connection_id(2_374_000 + worker as u64);
                    barrier.wait();
                    let result = runtime.execute_query(&format!(
                        "INSERT INTO uq (id,body) VALUES ({key},'writer{worker}')"
                    ));
                    clear_current_connection_id();
                    result.is_ok()
                })
            })
            .collect();
        let winners = workers
            .into_iter()
            .map(|worker| worker.join().expect("writer finishes"))
            .filter(|won| *won)
            .count();
        assert_eq!(winners, 1, "exactly one writer owns key {key}");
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
        runtime.exec("INSERT INTO uq (id,body) VALUES (2,'second')");
        assert!(
            runtime
                .execute_query("UPDATE uq SET id = id + 1 WHERE id = 1")
                .is_err(),
            "[{using}] id 2 is taken"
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
            "[{using}] two rows cannot both become 9"
        );
        assert_eq!(
            count(&runtime, "SELECT * FROM uq WHERE id = 9"),
            0,
            "[{using}]"
        );
        runtime
            .execute_query("UPDATE uq SET id = id + 10 WHERE id = 1")
            .unwrap_or_else(|error| panic!("[{using}] a free key is accepted: {error}"));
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
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let entity = reddb::EntityUseCases::new(&runtime);
        let mut ids = Vec::new();
        for key in [1, 2] {
            ids.push(
                entity
                    .create_row(CreateRowInput {
                        collection: "patched".into(),
                        fields: vec![
                            ("id".into(), reddb_types::Value::Integer(key)),
                            ("body".into(), reddb_types::Value::text("row")),
                        ],
                        ..Default::default()
                    })
                    .expect("create row")
                    .id,
            );
        }
        runtime.exec(&format!(
            "CREATE UNIQUE INDEX patched_id ON patched (id){using}"
        ));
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
        assert!(
            set_id(ids[1], 1.0).is_err(),
            "[{using}] patching row 2 onto key 1 must be rejected"
        );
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
        set_id(ids[1], 3.0).unwrap_or_else(|error| panic!("[{using}] free key: {error:?}"));
        assert_eq!(
            count(&runtime, "SELECT * FROM patched WHERE id = 3"),
            1,
            "[{using}]"
        );
    }
}
