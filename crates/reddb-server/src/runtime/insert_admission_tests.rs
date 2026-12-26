//! Every way of writing rows must refuse a caller who lacks the permission and
//! a server that does not accept writes. One row and several rows take
//! different code, and so do tables with and without a primary key, so each
//! case runs for all of them.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use reddb_types::Value;
use reddb_wire::legacy::{WireValue, MSG_BULK_OK};
use reddb_wire::redwire::{
    encode_bulk_binary_payload, encode_bulk_json_payload, encode_bulk_stream_rows_payload,
    encode_bulk_stream_start_payload,
};

use super::execution_context::{with_snapshot_bundle, SnapshotBundle};
use super::write_gate::LeaseGateState;
use crate::api::RedDBOptions;
use crate::application::ports::RuntimeEntityPort;
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{AuthConfig, AuthStore, Role, UserId};
use crate::replication::ReplicationRole;
use crate::wire::listener::{
    handle_bulk_insert, handle_bulk_insert_binary, handle_bulk_insert_binary_prevalidated,
    handle_stream_commit, handle_stream_rows, handle_stream_start,
};
use crate::RedDBRuntime;

const COLUMNS: [&str; 2] = ["id", "n"];
const TABLES: [&str; 2] = ["keyed", "plain"];

#[derive(Clone, Copy, Debug)]
enum Road {
    WireJson,
    WireBinary,
    WirePrevalidated,
    WireStream,
    Copy,
    Sql,
    SqlParams,
}

const ROADS: [Road; 7] = [
    Road::WireJson,
    Road::WireBinary,
    Road::WirePrevalidated,
    Road::WireStream,
    Road::Copy,
    Road::Sql,
    Road::SqlParams,
];

fn next_id() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(1_000);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn insert(runtime: &RedDBRuntime, road: Road, table: &str, rows: usize) -> Result<(), String> {
    let ids: Vec<i64> = (0..rows).map(|_| next_id()).collect();
    let wire_rows: Vec<Vec<WireValue>> = ids
        .iter()
        .map(|id| vec![WireValue::I64(*id), WireValue::I64(1)])
        .collect();
    let response = match road {
        Road::WireJson => {
            let objects: Vec<String> = ids
                .iter()
                .map(|id| format!(r#"{{"fields":{{"id":{id},"n":1}}}}"#))
                .collect();
            handle_bulk_insert(runtime, &encode_bulk_json_payload(table, &objects).unwrap())
        }
        Road::WireBinary => handle_bulk_insert_binary(
            runtime,
            &encode_bulk_binary_payload(table, &COLUMNS, &wire_rows).unwrap(),
        ),
        Road::WirePrevalidated => handle_bulk_insert_binary_prevalidated(
            runtime,
            &encode_bulk_binary_payload(table, &COLUMNS, &wire_rows).unwrap(),
        ),
        Road::WireStream => {
            let mut session = None;
            handle_stream_start(
                &encode_bulk_stream_start_payload(table, &COLUMNS).unwrap(),
                &mut session,
            );
            handle_stream_rows(
                runtime,
                &encode_bulk_stream_rows_payload(&wire_rows, COLUMNS.len()).unwrap(),
                &mut session,
            );
            handle_stream_commit(runtime, &mut session)
        }
        Road::Copy => {
            return runtime
                .create_rows_batch_columnar_count(
                    table.to_string(),
                    Arc::new(COLUMNS.map(String::from).to_vec()),
                    ids.iter()
                        .map(|id| vec![Value::Integer(*id), Value::Integer(1)])
                        .collect(),
                    false,
                )
                .map(|_| ())
                .map_err(|error| error.to_string())
        }
        Road::Sql => {
            let tuples: Vec<String> = ids.iter().map(|id| format!("({id}, 1)")).collect();
            return runtime
                .execute_query(&format!(
                    "INSERT INTO {table} (id, n) VALUES {}",
                    tuples.join(", ")
                ))
                .map(|_| ())
                .map_err(|error| error.to_string());
        }
        Road::SqlParams => {
            let tuples: Vec<String> = (0..rows)
                .map(|row| format!("(${}, ${})", row * 2 + 1, row * 2 + 2))
                .collect();
            let params: Vec<Value> = ids
                .iter()
                .flat_map(|id| [Value::Integer(*id), Value::Integer(1)])
                .collect();
            return runtime
                .execute_query_with_params(
                    &format!("INSERT INTO {table} (id, n) VALUES {}", tuples.join(", ")),
                    &params,
                )
                .map(|_| ())
                .map_err(|error| error.to_string());
        }
    };
    if response.get(4) == Some(&MSG_BULK_OK) {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&response[5..]).into_owned())
    }
}

/// Rows and the sum of `n`, read below the permission checks.
fn contents(runtime: &RedDBRuntime, table: &str) -> (usize, i64) {
    let mut rows = 0;
    let mut sum = 0;
    let manager = runtime.db().store().get_collection(table).expect("table");
    manager.for_each_entity(|entity| {
        if entity.xmax == 0 {
            let row = entity.data.as_row().expect("table row");
            rows += 1;
            sum += match row.get_field("n") {
                Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                other => panic!("unexpected value for n: {other:?}"),
            };
        }
        true
    });
    (rows, sum)
}

fn runtime_with_tables() -> (tempfile::TempDir, RedDBRuntime) {
    let dir = tempfile::tempdir().expect("temp dir");
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("data.rdb")))
        .expect("runtime");
    for statement in [
        "CREATE TABLE keyed (id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE TABLE plain (id INTEGER, n INTEGER)",
        "INSERT INTO keyed (id, n) VALUES (1, 10)",
        "INSERT INTO plain (id, n) VALUES (1, 10)",
    ] {
        runtime.execute_query(statement).expect(statement);
    }
    (dir, runtime)
}

fn caller(name: &str, role: Role) -> SnapshotBundle {
    SnapshotBundle {
        anonymous: false,
        peer: Default::default(),
        snapshot: None,
        auth: Some((name.to_string(), role)),
        auth_principal: Some(UserId::platform(name)),
        tenant: None,
    }
}

fn no_caller(tenant: Option<&str>) -> SnapshotBundle {
    SnapshotBundle {
        anonymous: false,
        peer: Default::default(),
        snapshot: None,
        auth: None,
        auth_principal: None,
        tenant: tenant.map(str::to_string),
    }
}

/// A store as a new server has it: without a policy, the role allows nothing.
fn policy_only_store() -> Arc<AuthStore> {
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    store
}

/// Four users: only `inserter` may insert.
fn install_users(runtime: &RedDBRuntime) -> Vec<(SnapshotBundle, bool)> {
    let store = policy_only_store();
    for (id, action) in [("may_select", "select"), ("may_insert", "insert")] {
        store
            .put_policy(
                Policy::from_json_str(&format!(
                    r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["collection:*","table:*"]}}]}}"#
                ))
                .expect("policy"),
            )
            .expect("put policy");
    }
    let users = [
        ("no_grant", Role::Write, None, false),
        ("selecter", Role::Write, Some("may_select"), false),
        ("reader", Role::Read, None, false),
        ("inserter", Role::Write, Some("may_insert"), true),
    ];
    let callers = users
        .into_iter()
        .map(|(name, role, policy, allowed)| {
            store.create_user(name, "password", role).expect("user");
            if let Some(policy) = policy {
                store
                    .attach_policy(PrincipalRef::User(UserId::platform(name)), policy)
                    .expect("attach policy");
            }
            (caller(name, role), allowed)
        })
        .collect();
    runtime.set_auth_store(store);
    callers
}

#[test]
fn every_insert_road_needs_the_insert_permission() {
    let (_dir, runtime) = runtime_with_tables();
    let mut wrong = Vec::new();
    for (bundle, allowed) in install_users(&runtime) {
        let name = bundle.auth.as_ref().expect("caller").0.clone();
        for table in TABLES {
            for road in ROADS {
                for rows in [1, 2, 3] {
                    let before = contents(&runtime, table).0;
                    let result =
                        with_snapshot_bundle(&bundle, || insert(&runtime, road, table, rows));
                    let written = contents(&runtime, table).0 - before;
                    let expected = if allowed { rows } else { 0 };
                    if result.is_ok() != allowed || written != expected {
                        wrong.push(format!(
                            "{name}: {road:?} of {rows} row(s) into {table}: wrote {written}, answered {result:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `(statement, parameters)`. The first three take the fast UPDATE path.
fn updates() -> Vec<(&'static str, Vec<Value>)> {
    vec![
        ("UPDATE keyed SET n = n + 1 WHERE id = 1", Vec::new()),
        (
            "UPDATE keyed SET n = $1 WHERE id = $2",
            vec![Value::Integer(77), Value::Integer(1)],
        ),
        (
            "UPDATE keyed SET n = n + $1 WHERE id = $2",
            vec![Value::Integer(1), Value::Integer(1)],
        ),
        ("UPDATE keyed SET n = 50 WHERE id = 1", Vec::new()),
        ("UPDATE keyed SET n = n + 1 WHERE id > 0", Vec::new()),
        ("DELETE FROM keyed WHERE id = 1", Vec::new()),
    ]
}

/// The statements the fast UPDATE path is meant for, sent straight to it.
/// `None` means that it left the statement to the normal path.
fn fast_updates(runtime: &RedDBRuntime) -> Vec<Option<bool>> {
    updates()
        .into_iter()
        .take(3)
        .map(|(statement, params)| {
            if params.is_empty() {
                runtime.try_fast_literal_point_update(statement)
            } else {
                runtime.try_fast_param_update(statement, &params)
            }
            .map(|result| result.is_ok())
        })
        .collect()
}

fn run_update(runtime: &RedDBRuntime, statement: &str, params: &[Value]) -> bool {
    if params.is_empty() {
        runtime.execute_query(statement)
    } else {
        runtime.execute_query_with_params(statement, params)
    }
    .is_ok()
}

#[test]
fn a_server_that_refuses_writes_refuses_them_on_every_road() {
    let (_dir, runtime) = runtime_with_tables();

    // While writable, everything works, and the fast UPDATE path takes the
    // statements it is meant for. Otherwise the checks below prove nothing.
    for table in TABLES {
        for road in ROADS {
            for rows in [1, 2, 3] {
                let before = contents(&runtime, table).0;
                insert(&runtime, road, table, rows).unwrap_or_else(|error| {
                    panic!("writable: {road:?} of {rows} row(s) into {table}: {error}")
                });
                assert_eq!(
                    contents(&runtime, table).0 - before,
                    rows,
                    "{road:?} {table}"
                );
            }
        }
    }
    assert_eq!(fast_updates(&runtime), vec![Some(true); 3]);

    let refuse: [(&str, fn(&RedDBRuntime)); 3] = [
        ("read-only", |runtime| {
            runtime.write_gate().set_read_only(true);
        }),
        ("replica", |runtime| {
            runtime.write_gate().set_role(ReplicationRole::Replica {
                primary_addr: "http://127.0.0.1:1".to_string(),
            });
        }),
        ("lease lost", |runtime| {
            runtime
                .write_gate()
                .set_lease_state(LeaseGateState::NotHeld);
        }),
    ];
    let mut wrong = Vec::new();
    for (state, enter) in refuse {
        enter(&runtime);
        for table in TABLES {
            for road in ROADS {
                for rows in [1, 2, 3] {
                    let before = contents(&runtime, table);
                    let result = insert(&runtime, road, table, rows);
                    if result.is_ok() || contents(&runtime, table) != before {
                        wrong.push(format!(
                            "{state}: {road:?} of {rows} row(s) into {table}: {result:?}"
                        ));
                    }
                }
            }
        }
        for (statement, params) in updates() {
            let before = contents(&runtime, "keyed");
            let accepted = run_update(&runtime, statement, &params);
            if accepted || contents(&runtime, "keyed") != before {
                wrong.push(format!("{state}: {statement}: accepted {accepted}"));
            }
        }
        if fast_updates(&runtime).contains(&Some(true)) {
            wrong.push(format!("{state}: the fast UPDATE path wrote"));
        }
        runtime.write_gate().set_read_only(false);
        runtime.write_gate().set_role(ReplicationRole::Standalone);
        runtime
            .write_gate()
            .set_lease_state(LeaseGateState::NotRequired);
        assert!(
            insert(&runtime, Road::WireBinary, "keyed", 2).is_ok(),
            "{state}: the test must leave the server writable again"
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The prevalidated writer checks the tenant of each row, with and without a
/// caller identity.
#[test]
fn columnar_writers_keep_rows_in_the_active_tenant() {
    let (_dir, runtime) = runtime_with_tables();
    let active = no_caller(Some("acme"));
    let columns = Arc::new(vec!["id".to_string(), "org".to_string()]);
    for (table, id) in [("keyed_t", "INTEGER PRIMARY KEY"), ("plain_t", "INTEGER")] {
        runtime
            .execute_query(&format!(
                "CREATE TABLE {table} (id {id}, org TEXT) TENANT BY (org)"
            ))
            .expect("tenant table");
        for prevalidated in [false, true] {
            for (org, allowed) in [("other", false), ("acme", true)] {
                for count in [1, 2] {
                    let rows: Vec<Vec<Value>> = (0..count)
                        .map(|_| vec![Value::Integer(next_id()), Value::text(org)])
                        .collect();
                    let result = with_snapshot_bundle(&active, || {
                        if prevalidated {
                            runtime.create_rows_batch_prevalidated_columnar(
                                table.to_string(),
                                Arc::clone(&columns),
                                rows,
                            )
                        } else {
                            runtime.create_rows_batch_columnar_count(
                                table.to_string(),
                                Arc::clone(&columns),
                                rows,
                                false,
                            )
                        }
                    });
                    assert_eq!(
                        result.is_ok(),
                        allowed,
                        "{count} row(s) of '{org}' into {table}, prevalidated {prevalidated}: {result:?}"
                    );
                }
            }
        }
    }
}

/// The fast UPDATE path asks for the rights of the caller at every execution
/// and leaves the refusal to the normal path. Every caller must still be refused
/// by a server that does not accept writes.
#[test]
fn a_logged_in_update_takes_the_fast_path_only_with_the_right() {
    let (_dir, runtime) = runtime_with_tables();
    let refused_when_read_only = |who: &str, call: &dyn Fn(&str, &[Value]) -> bool| {
        runtime.write_gate().set_read_only(true);
        for (statement, params) in updates() {
            let before = contents(&runtime, "keyed");
            assert!(!call(statement, &params), "{who}, read-only: {statement}");
            assert_eq!(contents(&runtime, "keyed"), before, "{who}: {statement}");
        }
        runtime.write_gate().set_read_only(false);
    };

    // Without a login: the fast path.
    assert_eq!(fast_updates(&runtime), vec![Some(true); 3]);
    refused_when_read_only("no login", &|statement, params| {
        run_update(&runtime, statement, params)
    });

    let store = policy_only_store();
    store
        .create_user("no_grant", "password", Role::Write)
        .expect("user");
    store
        .create_user("updater", "password", Role::Write)
        .expect("user");
    runtime.set_auth_store(Arc::clone(&store));
    // The role decides before the first grant or policy exists.
    let updater = caller("updater", Role::Write);
    let no_grant = caller("no_grant", Role::Write);
    for user in [&updater, &no_grant] {
        assert_eq!(
            with_snapshot_bundle(user, || fast_updates(&runtime)),
            vec![Some(true); 3]
        );
    }
    store
        .put_policy(
            Policy::from_json_str(
                r#"{"id":"may_update","version":1,"statements":[{"effect":"allow","actions":["select","update"],"resources":["collection:*","table:*","column:*"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("put policy");
    store
        .attach_policy(
            PrincipalRef::User(UserId::platform("updater")),
            "may_update",
        )
        .expect("attach policy");
    for (user, answer) in [(&updater, Some(true)), (&no_grant, None)] {
        assert_eq!(
            with_snapshot_bundle(user, || fast_updates(&runtime)),
            vec![answer; 3]
        );
    }
    for (statement, params) in updates().into_iter().take(3) {
        let before = contents(&runtime, "keyed");
        assert!(
            !with_snapshot_bundle(&no_grant, || run_update(&runtime, statement, &params)),
            "no grant: {statement}"
        );
        assert_eq!(contents(&runtime, "keyed"), before, "no grant: {statement}");
        assert!(
            with_snapshot_bundle(&updater, || run_update(&runtime, statement, &params)),
            "updater: {statement}"
        );
        assert_ne!(contents(&runtime, "keyed"), before, "updater: {statement}");
    }
    refused_when_read_only("updater", &|statement, params| {
        with_snapshot_bundle(&updater, || run_update(&runtime, statement, params))
    });
}

/// SQL `INSERT` refuses a column that a policy denies the caller. The rule is
/// about the data, so every other road must apply it too.
#[test]
fn a_denied_column_is_denied_on_every_road() {
    let (_dir, runtime) = runtime_with_tables();
    runtime
        .execute_query("CREATE TABLE defaulted (id INTEGER, n INTEGER DEFAULT 5)")
        .expect("table");
    let store = policy_only_store();
    for (id, statements) in [
        (
            "all_columns",
            r#"{"effect":"allow","actions":["insert"],"resources":["collection:*","table:*"]}"#,
        ),
        (
            "not_n",
            r#"{"effect":"allow","actions":["insert"],"resources":["collection:*","table:*"]},
               {"effect":"deny","actions":["insert"],"resources":["column:*.n"]}"#,
        ),
    ] {
        store
            .put_policy(
                Policy::from_json_str(&format!(
                    r#"{{"id":"{id}","version":1,"statements":[{statements}]}}"#
                ))
                .expect("policy"),
            )
            .expect("put policy");
        store
            .create_user(id, "password", Role::Write)
            .expect("user");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(id)), id)
            .expect("attach policy");
    }
    runtime.set_auth_store(store);

    let mut wrong = Vec::new();
    for (name, allowed) in [("all_columns", true), ("not_n", false)] {
        let user = caller(name, Role::Write);
        for table in TABLES {
            for road in ROADS {
                for rows in [1, 2] {
                    let before = contents(&runtime, table).0;
                    let result =
                        with_snapshot_bundle(&user, || insert(&runtime, road, table, rows));
                    let written = contents(&runtime, table).0 - before;
                    if result.is_ok() != allowed || written != if allowed { rows } else { 0 } {
                        wrong.push(format!(
                            "{name}: {road:?} of {rows} row(s) into {table}: wrote {written}, answered {result:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // The rule covers what the caller sends, not what the server fills in.
    let not_n = caller("not_n", Role::Write);
    with_snapshot_bundle(&not_n, || {
        runtime.create_row(crate::application::CreateRowInput {
            collection: "defaulted".to_string(),
            fields: vec![("id".to_string(), Value::Integer(1))],
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
    })
    .expect("the denied column has a default");
    assert_eq!(contents(&runtime, "defaulted"), (1, 5));

    // The same for the numbers of a `SERIAL` column, also where a `CHECK` needs
    // the rows with their names.
    for rule in ["", " CHECK (id > 0)"] {
        for sql in [
            "DROP TABLE IF EXISTS t".to_string(),
            format!("CREATE TABLE t (id INTEGER{rule}, n SERIAL)"),
        ] {
            runtime.execute_query(&sql).expect(&sql);
        }
        let mut stored = 0;
        for rows in [1, 2] {
            let ids: Vec<i64> = (0..rows).map(|_| next_id()).collect();
            let wire: Vec<_> = ids.iter().map(|id| vec![WireValue::I64(*id)]).collect();
            for road in super::bulk_rule_tests::ROADS {
                with_snapshot_bundle(&not_n, || {
                    super::bulk_rule_tests::load(&runtime, road, &["id"], &wire)
                })
                .unwrap_or_else(|error| panic!("{road} of {rows} row(s){rule}: {error}"));
            }
            let values = ids.iter().map(|id| vec![Value::Integer(*id)]).collect();
            with_snapshot_bundle(&not_n, || {
                let names = Arc::new(vec!["id".to_string()]);
                runtime.create_rows_batch_columnar_count("t".to_string(), names, values, false)
            })
            .unwrap_or_else(|error| panic!("copy of {rows} row(s){rule}: {error}"));
            stored += 4 * rows;
        }
        let sum = (stored * (stored + 1) / 2) as i64;
        assert_eq!(contents(&runtime, "t"), (stored, sum), "{rule}");
    }
}

/// The refusal of a caller who may not insert is the same for a key that is
/// there and one that isn't.
#[test]
fn a_refused_insert_does_not_tell_whether_the_key_exists() {
    use crate::application::{CreateRowInput, CreateRowsBatchInput};

    let (_dir, runtime) = runtime_with_tables();
    runtime
        .execute_query("INSERT INTO keyed (id, n) VALUES (700, 1)")
        .expect("row");
    install_users(&runtime);
    let user = caller("no_grant", Role::Write);
    let row = |id: i64| CreateRowInput {
        collection: "keyed".to_string(),
        fields: vec![
            ("id".to_string(), Value::Integer(id)),
            ("n".to_string(), Value::Integer(2)),
        ],
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    };
    let answers = |id: i64| {
        with_snapshot_bundle(&user, || {
            [
                runtime.create_row(row(id)).map(drop),
                runtime
                    .create_rows_batch(CreateRowsBatchInput {
                        collection: "keyed".to_string(),
                        rows: vec![row(id), row(id + 1)],
                        suppress_events: false,
                    })
                    .map(drop),
                runtime
                    .create_rows_batch_columnar(
                        "keyed".to_string(),
                        Arc::new(COLUMNS.map(str::to_string).to_vec()),
                        vec![vec![Value::Integer(id), Value::Integer(2)]],
                    )
                    .map(drop),
            ]
        })
        .map(|answer| answer.expect_err("no grant").to_string())
    };
    let before = contents(&runtime, "keyed");
    let there = answers(700);
    assert!(
        there.iter().all(|error| error.contains("action=`insert`")),
        "{there:?}"
    );
    assert_eq!(there, answers(800));
    assert_eq!(contents(&runtime, "keyed"), before);
}

/// Only SQL `INSERT` seals ledger rows and verifies signatures. A row that
/// arrives another way would break the chain or be stored without a signature.
#[test]
fn a_ledger_only_takes_rows_from_sql() {
    let (_dir, runtime) = runtime_with_tables();
    let signer = "ab".repeat(32);
    runtime
        .execute_query("CREATE COLLECTION chain KIND blockchain")
        .expect("ledger");
    runtime
        .execute_query(&format!(
            "CREATE COLLECTION signed KIND blockchain SIGNED_BY ('{signer}')"
        ))
        .expect("signed ledger");
    let rows_in = |table: &str| {
        runtime
            .db()
            .store()
            .get_collection(table)
            .expect("ledger")
            .count()
    };
    let mut wrong = Vec::new();
    for table in ["chain", "signed"] {
        for road in ROADS {
            for rows in [1, 2] {
                let sql = matches!(road, Road::Sql | Road::SqlParams);
                let expected = if sql && table == "chain" { rows } else { 0 };
                let before = rows_in(table);
                let result = insert(&runtime, road, table, rows);
                let written = rows_in(table) - before;
                if written != expected || result.is_ok() != (expected > 0) {
                    wrong.push(format!(
                        "{road:?} of {rows} row(s) into {table}: wrote {written}, answered {result:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let outcome =
        crate::runtime::blockchain_kind::try_verify_chain_outcome_for_db(&runtime.db(), "chain")
            .expect("verify");
    assert!(
        outcome.is_some_and(|outcome| outcome.ok),
        "the chain is whole"
    );
}

/// Functions that write to the store below the insert checks. Each one that
/// stores rows for a client must call `admit_row_insert`, or be reached only
/// from a function that does. Check that before you add a line here.
const DIRECT_STORE_WRITERS: &[(&str, &str)] = &[
    // Client rows. These call `admit_row_insert`, or `apply_inner` and
    // `apply_columnar_inner` do before them.
    (
        "application/ports_impls_entity.rs",
        "create_rows_batch_prevalidated_columnar_with_outputs",
    ),
    (
        "application/ports_impls_entity.rs",
        "try_create_rows_batch_columnar_parallel",
    ),
    ("runtime/mutation.rs", "append_one"),
    ("runtime/mutation.rs", "apply_columnar_with_topology"),
    ("runtime/mutation.rs", "store_batch"),
    // Other models, with their own permission and write checks.
    ("runtime/impl_kv/transactions.rs", "store_vault_write"),
    ("runtime/impl_queue.rs", "enqueue_event_payload_raw"),
    ("runtime/impl_queue.rs", "execute_queue_command_inner"),
    ("runtime/impl_queue.rs", "insert_moved_queue_message"),
    (
        "runtime/impl_queue.rs",
        "insert_moved_queue_message_payload",
    ),
    ("server/handlers_metrics.rs", "insert_metrics_samples"),
    // Rows that the server writes for itself.
    ("application/topology_collections.rs", "refresh"),
    ("application/topology_collections.rs", "write_meta"),
    ("cli/bootstrap_manifest.rs", "insert_config_value"),
    ("ec/transactions.rs", "create_transaction"),
    ("log/store.rs", "append_checked"),
    ("log/store.rs", "flush_buffer"),
    ("replication/logical.rs", "apply_member_inner"),
    ("runtime/batch_insert.rs", "insert_receipt_by_digest"),
    ("runtime/cold_keyed_models.rs", "insert_unrelated_overlay"),
    (
        "runtime/continuous_materialized_view.rs",
        "follow_descriptor",
    ),
    (
        "runtime/continuous_materialized_view.rs",
        "persist_descriptor",
    ),
    (
        "runtime/continuous_materialized_view.rs",
        "record_owner_tenant",
    ),
    ("runtime/control_events.rs", "emit"),
    ("runtime/function_catalog.rs", "persist"),
    ("runtime/impl_ddl.rs", "install_blockchain_kind"),
    ("runtime/impl_migrations.rs", "insert_meta_row"),
    (
        "runtime/impl_physical.rs",
        "materialize_metrics_rollups_for_retention",
    ),
    ("runtime/impl_probabilistic.rs", "write_sketch_state_row"),
    ("runtime/impl_queue.rs", "insert_meta_row"),
    (
        "runtime/impl_runtime_index_registry.rs",
        "append_runtime_index_descriptor",
    ),
    (
        "runtime/impl_runtime_index_registry.rs",
        "persist_runtime_index_drop",
    ),
    ("runtime/impl_search.rs", "insert_ask_audit_json_row"),
    (
        "runtime/impl_serverless.rs",
        "serverless_collection_snapshot_bytes",
    ),
    ("runtime/impl_timeseries.rs", "intern"),
    ("runtime/impl_timeseries.rs", "intern_timeseries_series"),
    ("runtime/impl_timeseries.rs", "maintain_tag_index"),
    (
        "runtime/impl_timeseries.rs",
        "maintain_timeseries_tag_index",
    ),
    ("runtime/impl_timeseries.rs", "save_timeseries_metadata"),
    ("runtime/mvcc_lifecycle.rs", "insert_vcs_state_version"),
    ("runtime/query_audit.rs", "emit"),
    ("server/handlers_metrics.rs", "materialize_metrics_rollups"),
];

/// A fast path once wrote rows straight to the store and skipped every check.
/// This finds the next one: a function that is not listed above.
#[test]
fn every_direct_store_writer_is_known() {
    const CALLS: [&str; 6] = [
        ".insert_auto(",
        ".insert_auto_staged(",
        ".insert_auto_enqueued",
        ".bulk_insert(",
        ".bulk_insert_pre",
        ".insert_vault_version(",
    ];
    fn visit(dir: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("source folder") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                visit(&path, files);
            } else {
                files.push(path);
            }
        }
    }
    /// The name in a line such as `pub(crate) fn name<T>(`.
    fn function_name(line: &str) -> Option<&str> {
        let line = line.trim_start();
        if line.starts_with("//") {
            return None;
        }
        let start = line
            .strip_prefix("fn ")
            .or_else(|| line.split_once(" fn ").map(|(_, rest)| rest))?;
        let end = start.find(|c: char| !c.is_alphanumeric() && c != '_')?;
        (matches!(start.as_bytes()[end], b'(' | b'<') && end > 0).then(|| &start[..end])
    }

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    visit(&root, &mut files);
    let mut found = std::collections::BTreeSet::new();
    for path in files {
        let name = path
            .strip_prefix(&root)
            .expect("below src")
            .to_string_lossy()
            .replace('\\', "/");
        // The store itself, and files that hold only tests.
        if !name.ends_with(".rs")
            || name.starts_with("storage/")
            || name.contains("test")
            || name.contains("bench")
            || name.contains("fault")
        {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("source file");
        // Functions by indentation, so a nested helper does not hide the
        // function around it.
        let mut open: Vec<(usize, String)> = Vec::new();
        let mut lines = source.lines().peekable();
        while let Some(line) = lines.next() {
            if line == "#[cfg(test)]"
                && lines
                    .peek()
                    .is_some_and(|next| next.contains("mod ") && next.ends_with('{'))
            {
                break;
            }
            let indent = line.len() - line.trim_start().len();
            if line.trim_start() == "}" {
                open.retain(|(depth, _)| *depth < indent);
            } else if let Some(function) = function_name(line) {
                open.retain(|(depth, _)| *depth < indent);
                open.push((indent, function.to_string()));
            }
            if CALLS.iter().any(|call| line.contains(call)) {
                let function = open
                    .iter()
                    .rev()
                    .find(|(depth, _)| *depth < indent)
                    .map_or("", |(_, function)| function.as_str());
                found.insert((name.clone(), function.to_string()));
            }
        }
    }
    let known: std::collections::BTreeSet<(String, String)> = DIRECT_STORE_WRITERS
        .iter()
        .map(|(file, function)| (file.to_string(), function.to_string()))
        .collect();
    let new: Vec<_> = found.difference(&known).collect();
    assert!(
        new.is_empty(),
        "new functions write to the store directly: {new:?}. Client rows must pass `admit_row_insert` first; see DIRECT_STORE_WRITERS"
    );
    let gone: Vec<_> = known.difference(&found).collect();
    assert!(
        gone.is_empty(),
        "remove from DIRECT_STORE_WRITERS: {gone:?}"
    );
}
