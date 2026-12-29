#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::sync::Arc;

use reddb::auth::{AuthConfig, AuthStore, Role};
use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb::{RedDBOptions, RedDBRuntime};

fn runtime_with_auth() -> (RedDBRuntime, Arc<AuthStore>, support::TempDataDir) {
    let dir = support::temp_data_dir("e2e-issue-755");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.join("data.rdb")))
        .expect("runtime");
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store.set_enforcement_mode(reddb::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
    store.create_user("admin", "p", Role::Admin).unwrap();
    store.create_user("alice", "p", Role::Write).unwrap();
    rt.set_auth_store(Arc::clone(&store));
    (rt, store, dir)
}

fn as_user<T>(name: &str, role: Role, f: impl FnOnce() -> T) -> T {
    set_current_auth_identity(name.to_string(), role);
    let out = f();
    clear_current_auth_identity();
    out
}

fn attach_alice_policy(store: &AuthStore, id: &str, statements: &str) {
    let policy = format!(
        r#"{{
        "id":"{id}",
        "version":1,
        "statements":{statements}
    }}"#
    );
    store
        .put_policy(reddb::auth::policies::Policy::from_json_str(&policy).unwrap())
        .unwrap();
    store
        .attach_policy(
            reddb::auth::store::PrincipalRef::User(reddb::auth::UserId::platform("alice")),
            id,
        )
        .unwrap();
}

fn err_string<T: std::fmt::Debug>(result: Result<T, reddb::RedDBError>) -> String {
    format!("{:?}", result.unwrap_err())
}

fn setup_queue(rt: &RedDBRuntime, queue: &str) {
    as_user("admin", Role::Admin, || {
        rt.execute_query(&format!("CREATE QUEUE {queue}")).unwrap();
    });
}

#[test]
fn catalog_advertises_granular_queue_actions() {
    use reddb::auth::action_catalog::{is_valid_action, lookup};

    for action in &[
        "queue:enqueue",
        "queue:read",
        "queue:peek",
        "queue:ack",
        "queue:nack",
        "queue:retry",
        "queue:dlq:move",
        "queue:purge",
        "queue:presence:read",
        "queue:*",
    ] {
        assert!(is_valid_action(action), "missing catalog entry: {action}");
        let entry = lookup(action).expect("lookup entry");
        assert!(
            !entry.gates_description.is_empty(),
            "{action} missing gates_description",
        );
    }
}

#[test]
fn enqueue_allowed_with_queue_enqueue_grant() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    attach_alice_policy(
        &store,
        "queue-enqueue-jobs",
        r#"[
            {"effect":"allow","actions":["queue:enqueue"],"resources":["queue:jobs"]}
        ]"#,
    );

    as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE PUSH jobs 'work'")
    })
    .unwrap();
}

#[test]
fn enqueue_denied_returns_structured_reason() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    attach_alice_policy(
        &store,
        "queue-peek-only",
        r#"[
            {"effect":"allow","actions":["queue:peek"],"resources":["queue:jobs"]}
        ]"#,
    );

    let err = err_string(as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE PUSH jobs 'work'")
    }));
    assert!(err.contains("action=`queue:enqueue`"), "got {err}");
    assert!(err.contains("resource=`queue:jobs`"), "got {err}");
    assert!(err.contains("denied by IAM policy"), "got {err}");
}

#[test]
fn peek_allowed_with_queue_peek_grant() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    as_user("admin", Role::Admin, || {
        rt.execute_query("QUEUE PUSH jobs 'work'").unwrap();
    });
    attach_alice_policy(
        &store,
        "queue-peek-jobs",
        r#"[
            {"effect":"allow","actions":["queue:peek"],"resources":["queue:jobs"]}
        ]"#,
    );

    let r = as_user("alice", Role::Write, || rt.execute_query("QUEUE PEEK jobs")).unwrap();
    assert_eq!(r.result.records.len(), 1);
}

#[test]
fn typed_queue_select_succeeds_with_queue_peek_grant() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    as_user("admin", Role::Admin, || {
        rt.execute_query("QUEUE PUSH jobs 'work'").unwrap();
    });
    attach_alice_policy(
        &store,
        "queue-peek-select",
        r#"[
            {"effect":"allow","actions":["queue:peek"],"resources":["queue:jobs"]}
        ]"#,
    );
    as_user("alice", Role::Write, || {
        rt.execute_query("SELECT * FROM QUEUE jobs")
    })
    .unwrap();
}

#[test]
fn read_pop_denied_without_queue_read_grant() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    as_user("admin", Role::Admin, || {
        rt.execute_query("QUEUE PUSH jobs 'work'").unwrap();
    });
    attach_alice_policy(
        &store,
        "queue-enqueue-only",
        r#"[
            {"effect":"allow","actions":["queue:enqueue"],"resources":["queue:jobs"]}
        ]"#,
    );

    let err = err_string(as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE POP jobs")
    }));
    assert!(err.contains("action=`queue:read`"), "got {err}");
    assert!(err.contains("resource=`queue:jobs`"), "got {err}");
}

#[test]
fn ack_and_nack_are_independently_grantable() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    as_user("admin", Role::Admin, || {
        rt.execute_query("QUEUE PUSH jobs 'a'").unwrap();
        rt.execute_query("QUEUE PUSH jobs 'b'").unwrap();
    });

    attach_alice_policy(
        &store,
        "queue-ack-only",
        r#"[
            {"effect":"allow","actions":["queue:read","queue:ack"],"resources":["queue:jobs"]}
        ]"#,
    );

    let ack_err = err_string(as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE ACK jobs GROUP g '1'")
    }));
    assert!(
        !ack_err.contains("denied by IAM policy"),
        "ack should pass the IAM gate, got {ack_err}"
    );

    let nack_err = err_string(as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE NACK jobs GROUP g '1'")
    }));
    assert!(nack_err.contains("action=`queue:nack`"), "got {nack_err}");
}

#[test]
fn purge_requires_dedicated_grant() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    attach_alice_policy(
        &store,
        "queue-no-purge",
        r#"[
            {"effect":"allow","actions":[
                "queue:enqueue","queue:read","queue:peek","queue:ack","queue:nack"
            ],"resources":["queue:jobs"]}
        ]"#,
    );

    let err = err_string(as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE PURGE jobs")
    }));
    assert!(err.contains("action=`queue:purge`"), "got {err}");

    attach_alice_policy(
        &store,
        "queue-purge-jobs",
        r#"[
            {"effect":"allow","actions":["queue:purge"],"resources":["queue:jobs"]}
        ]"#,
    );
    as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE PURGE jobs")
    })
    .unwrap();
}

#[test]
fn dlq_move_uses_dedicated_action() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    setup_queue(&rt, "jobs_dlq");

    attach_alice_policy(
        &store,
        "queue-no-dlq",
        r#"[
            {"effect":"allow","actions":["queue:read","queue:peek","queue:enqueue"],"resources":["queue:jobs","queue:jobs_dlq"]}
        ]"#,
    );
    let err = err_string(as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE MOVE FROM jobs TO jobs_dlq")
    }));
    assert!(err.contains("action=`queue:dlq:move`"), "got {err}");
    assert!(err.contains("resource=`queue:jobs`"), "got {err}");
}

#[test]
fn a_move_needs_the_right_to_push_into_the_target() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    setup_queue(&rt, "other");
    as_user("admin", Role::Admin, || {
        rt.execute_query("QUEUE PUSH jobs 'a'").unwrap();
    });
    attach_alice_policy(
        &store,
        "queue-own",
        r#"[
            {"effect":"allow","actions":["queue:*"],"resources":["queue:jobs"]},
            {"effect":"allow","actions":["queue:peek"],"resources":["queue:other"]}
        ]"#,
    );
    let moved = || {
        as_user("alice", Role::Write, || {
            rt.execute_query("QUEUE MOVE FROM jobs TO other")
        })
    };
    let peek = |queue: &str| {
        let sql = format!("QUEUE PEEK {queue}");
        let answer = as_user("alice", Role::Write, || rt.execute_query(&sql)).unwrap();
        answer.result.records.len()
    };

    let err = err_string(moved());
    assert!(err.contains("action=`queue:enqueue`"), "got {err}");
    assert!(err.contains("resource=`queue:other`"), "got {err}");
    assert_eq!((peek("jobs"), peek("other")), (1, 0));

    attach_alice_policy(
        &store,
        "queue-target",
        r#"[
            {"effect":"allow","actions":["queue:enqueue"],"resources":["queue:other"]}
        ]"#,
    );
    moved().unwrap();
    assert_eq!((peek("jobs"), peek("other")), (0, 1));
}

#[test]
fn a_dead_letter_queue_needs_the_right_to_push_into_it() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    setup_queue(&rt, "other");
    attach_alice_policy(
        &store,
        "queue-own",
        r#"[
            {"effect":"allow","actions":["create","alter"],"resources":["collection:jobs*"]},
            {"effect":"allow","actions":["queue:*"],"resources":["queue:jobs*"]}
        ]"#,
    );
    let run = |sql: &str| as_user("alice", Role::Write, || rt.execute_query(sql));

    for sql in [
        "CREATE QUEUE jobs_a WITH DLQ other",
        "CREATE QUEUE IF NOT EXISTS jobs_a WITH DLQ other",
        "ALTER QUEUE jobs SET DLQ other",
        "CREATE QUEUE jobs_a WITH DLQ missing",
    ] {
        let err = err_string(run(sql));
        assert!(err.contains("action=`queue:enqueue`"), "{sql}: {err}");
    }
    run("CREATE QUEUE IF NOT EXISTS jobs WITH DLQ other").unwrap();
    run("CREATE QUEUE jobs_a WITH DLQ jobs_a_failed").unwrap();
    run("ALTER QUEUE jobs SET DLQ jobs_a_failed").unwrap();

    attach_alice_policy(
        &store,
        "queue-target",
        r#"[
            {"effect":"allow","actions":["queue:enqueue"],"resources":["queue:other","queue:missing"]}
        ]"#,
    );
    run("CREATE QUEUE jobs_b WITH DLQ other").unwrap();
    let err = err_string(run("CREATE QUEUE jobs_c WITH DLQ missing"));
    assert!(err.contains("create"), "got {err}");
    let store = rt.db().store();
    assert!(store.get_collection("missing").is_none() && store.get_collection("jobs_c").is_none());
}

#[test]
fn queue_wildcard_grants_every_operation() {
    let (rt, store, _dir) = runtime_with_auth();
    setup_queue(&rt, "jobs");
    attach_alice_policy(
        &store,
        "queue-wildcard",
        r#"[
            {"effect":"allow","actions":["queue:*"],"resources":["queue:jobs"]}
        ]"#,
    );

    as_user("alice", Role::Write, || {
        rt.execute_query("QUEUE PUSH jobs 'a'").unwrap();
        rt.execute_query("QUEUE PEEK jobs").unwrap();
        rt.execute_query("QUEUE PURGE jobs").unwrap();
    });
}
