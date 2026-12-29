//! A one-row write by key takes a short way past the parser and the statement
//! frame. It must answer and store exactly what the full executor does: for
//! every caller and beside open transactions. Every statement here runs in two
//! runtimes with the same history, one of them without the short way.

use std::sync::Arc;

use reddb_types::Value;

use super::execution_context::{
    set_current_connection_id, with_snapshot_bundle, RequestPeer, SnapshotBundle,
};
use super::impl_fast_path::{
    fast_param_insert_test_counters, FAST_PARAM_UPDATE_HITS, SHORT_WRITES_OFF,
};
use crate::api::RedDBOptions;
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{AuthConfig, AuthStore, Role, UserId};
use crate::replication::ReplicationConfig;
use crate::RedDBRuntime;

type Caller = (&'static str, Role);
const ROOT: Caller = ("root", Role::Admin);
const ANN: Caller = ("ann", Role::Write);
const BOB: Caller = ("bob", Role::Read);
const CALLERS: [Caller; 3] = [ROOT, ANN, BOB];

const ADD: &str = "UPDATE t SET n = n + 1 WHERE id = $1";
const SET: &str = "UPDATE t SET n = $1 WHERE id = $2";
const SET_HIDDEN: &str = "UPDATE t SET hidden = $1 WHERE id = $2";
const READ_HIDDEN: &str = "UPDATE t SET n = hidden + 1 WHERE id = $1";
const INSERT: &str = "INSERT INTO t (id, n, hidden) VALUES ($1, $2, $3)";

/// The statements, and whether a caller with every right takes the short way.
/// An UPDATE of a key that does not exist or with a wrong value is for the full
/// executor. The short way itself refuses to INSERT a key that exists.
fn statements() -> Vec<(&'static str, Vec<Value>, bool)> {
    let int = |values: &[i64]| values.iter().copied().map(Value::Integer).collect();
    vec![
        (ADD, int(&[1]), true),
        (ADD, int(&[99]), false),
        (SET, int(&[5, 1]), true),
        (SET, int(&[5, 99]), false),
        (SET_HIDDEN, int(&[7, 1]), true),
        (SET_HIDDEN, int(&[7, 99]), false),
        (READ_HIDDEN, int(&[1]), true),
        (READ_HIDDEN, int(&[99]), false),
        ("UPDATE t SET n = n + 1 WHERE id = 1", vec![], true),
        ("UPDATE t SET n = n + 1 WHERE id = 99", vec![], false),
        ("UPDATE t SET n = 5 WHERE id = 1", vec![], true),
        ("UPDATE t SET n = 5 WHERE id = 99", vec![], false),
        ("UPDATE t SET hidden = 7 WHERE id = 1", vec![], true),
        ("UPDATE t SET n = 6, hidden = 8 WHERE id = 1", vec![], true),
        ("UPDATE t SET n = 'no number' WHERE id = 1", vec![], false),
        (INSERT, int(&[1, 1, 1]), true),
        (
            "INSERT INTO t (id, n, hidden) VALUES (1, 1, 1)",
            vec![],
            false,
        ),
        // A new key: every caller deletes it again below.
        (INSERT, int(&[50, 1, 1]), true),
        (
            "INSERT INTO t (id, n, hidden) VALUES (51, 1, 1)",
            vec![],
            false,
        ),
        (SET, vec![Value::Null, Value::Integer(1)], false),
        (
            SET,
            vec![Value::text("no number"), Value::Integer(1)],
            false,
        ),
    ]
}

fn bundle((name, role): Caller) -> SnapshotBundle {
    SnapshotBundle {
        anonymous: false,
        peer: RequestPeer::default(),
        snapshot: None,
        auth: Some((name.to_string(), role)),
        auth_principal: Some(UserId::platform(name)),
        tenant: None,
    }
}

/// The same history twice: with and without the short way.
struct Pair([RedDBRuntime; 2]);

impl Pair {
    fn new(open: impl Fn() -> RedDBRuntime) -> Self {
        let pair = Self([open(), open()]);
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, hidden INTEGER NOT NULL)",
            "INSERT INTO t (id, n, hidden) VALUES (1, 10, 100), (2, 20, 200)",
        ] {
            pair.setup(None, sql);
        }
        pair
    }

    fn in_memory() -> Self {
        Self::new(|| RedDBRuntime::in_memory().expect("runtime"))
    }

    fn setup(&self, caller: Option<Caller>, sql: &str) {
        let answer = self.run(caller, sql, &[]);
        assert!(answer.is_ok(), "{sql}: {answer:?}");
    }

    /// The answer, which must be the same both ways.
    fn run(&self, caller: Option<Caller>, sql: &str, params: &[Value]) -> Result<String, String> {
        let [short, long] = [false, true].map(|off| {
            SHORT_WRITES_OFF.set(off);
            let runtime = &self.0[usize::from(off)];
            let run = || {
                if params.is_empty() {
                    runtime.execute_query(sql)
                } else {
                    runtime.execute_query_with_params(sql, params)
                }
            };
            let answer = match caller {
                Some(caller) => with_snapshot_bundle(&bundle(caller), run),
                None => run(),
            };
            SHORT_WRITES_OFF.set(false);
            answer
                .map(|answer| {
                    let mut rows: Vec<String> = (answer.result.records.iter())
                        .map(|row| {
                            let names = ["id", "n", "hidden"];
                            format!("{:?}", names.map(|name| row.get(name).cloned()))
                        })
                        .collect();
                    rows.sort();
                    format!("{} changed, {rows:?}", answer.affected_rows)
                })
                .map_err(|error| error.to_string())
        });
        assert_eq!(short, long, "{caller:?}: {sql} {params:?}");
        short
    }

    fn rows(&self) -> String {
        self.run(None, "SELECT id, n, hidden FROM t", &[])
            .expect("rows")
    }

    /// Runs the statement and tells whether it took the short way.
    fn takes_short_way(&self, caller: Caller, sql: &str, params: &[Value]) -> bool {
        let used = || FAST_PARAM_UPDATE_HITS.get() + fast_param_insert_test_counters().0;
        let before = used();
        let _ = self.run(Some(caller), sql, params);
        used() > before
    }

    /// Every caller sends every statement twice, so the second time finds the
    /// plan that the caller before it left.
    fn compare_all(&self, when: &str) {
        for caller in CALLERS.into_iter().chain(CALLERS.into_iter().rev()) {
            for (sql, params, _) in statements() {
                let answer = self.run(Some(caller), sql, &params);
                let rows = self.rows();
                if answer.is_err() {
                    let again = self.run(Some(caller), sql, &params);
                    assert_eq!(answer, again, "{when}: {caller:?}: {sql}");
                    assert_eq!(rows, self.rows(), "{when}: {caller:?}: {sql}");
                }
            }
            self.setup(None, "DELETE FROM t WHERE id > 40");
        }
    }

    /// Two primaries, each with a file of its own in `directory`.
    fn primaries(directory: &std::path::Path) -> Self {
        let number = std::cell::Cell::new(0);
        Self::new(|| {
            number.set(number.get() + 1);
            let path = directory.join(format!("{}.rdb", number.get()));
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path).with_replication(ReplicationConfig::primary()),
            )
            .expect("primary")
        })
    }

    fn with_users(mode: PolicyEnforcementMode) -> Self {
        Self::in_memory().add_users(mode)
    }

    fn add_users(self, mode: PolicyEnforcementMode) -> Self {
        for runtime in &self.0 {
            let store = Arc::new(AuthStore::new(AuthConfig {
                enabled: true,
                require_auth: true,
                ..AuthConfig::default()
            }));
            for (name, role) in CALLERS {
                store.create_user(name, "password", role).expect("user");
            }
            store.set_enforcement_mode(mode);
            if mode == PolicyEnforcementMode::PolicyOnly {
                let all = r#"{"id":"root","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#;
                store
                    .put_policy(Policy::from_json_str(all).expect("policy"))
                    .expect("put policy");
                store
                    .attach_policy(PrincipalRef::User(UserId::platform("root")), "root")
                    .expect("attach policy");
            }
            runtime.set_auth_store(store);
        }
        self
    }
}

fn policy(id: &str, effect: &str, actions: &str, resources: &str) -> String {
    format!(
        r#"CREATE POLICY '{id}' AS '{{"id":"{id}","version":1,"statements":[{{"effect":"{effect}","actions":[{actions}],"resources":[{resources}]}}]}}'"#
    )
}

const EVERYTHING: &str = r#""table:*","collection:*","column:*""#;

#[test]
fn every_caller_gets_the_answer_of_the_full_executor() {
    let one = [Value::Integer(1)];

    // Rights by role and grant.
    let pair = Pair::with_users(PolicyEnforcementMode::LegacyRbac);
    assert!(pair.takes_short_way(ANN, ADD, &one), "ann has the role");
    let new = [60, 1, 1].map(Value::Integer);
    assert!(pair.takes_short_way(ANN, INSERT, &new), "ann has the role");
    assert!(!pair.takes_short_way(BOB, ADD, &one), "bob may only read");
    pair.compare_all("before the first grant");
    for sql in [
        "GRANT UPDATE ON TABLE t TO bob",
        "GRANT SELECT ON TABLE t TO ann",
        "GRANT INSERT ON TABLE t TO ann",
        "GRANT UPDATE ON TABLE t TO ann",
    ] {
        pair.setup(Some(ROOT), sql);
        pair.compare_all(sql);
    }
    assert!(pair.takes_short_way(ANN, ADD, &one), "ann may update");
    pair.setup(Some(ROOT), "REVOKE UPDATE ON TABLE t FROM ann");
    assert!(
        !pair.takes_short_way(ANN, ADD, &one),
        "ann may not any more"
    );
    pair.compare_all("after REVOKE");

    // Rights by policy.
    let pair = Pair::with_users(PolicyEnforcementMode::PolicyOnly);
    pair.compare_all("without a policy");
    pair.setup(
        Some(ROOT),
        &policy("all", "allow", r#""select","insert","update""#, EVERYTHING),
    );
    pair.setup(Some(ROOT), "ATTACH POLICY 'all' TO USER ann");
    pair.setup(Some(ROOT), "ATTACH POLICY 'all' TO USER bob");
    pair.compare_all("everything allowed");
    for (sql, params, short) in statements() {
        assert_eq!(
            pair.takes_short_way(ANN, sql, &params),
            short,
            "{sql} {params:?}"
        );
    }
    pair.setup(None, "DELETE FROM t WHERE id > 40");
    assert!(!pair.takes_short_way(BOB, ADD, &one), "bob may only read");
    for (id, actions, resources) in [
        ("no_change", r#""update""#, r#""column:t.hidden""#),
        ("no_read", r#""select""#, r#""column:t.hidden""#),
        ("no_new", r#""insert""#, r#""column:t.hidden""#),
        ("no_key", r#""select""#, r#""column:t.id""#),
        ("no_table", r#""update""#, r#""collection:t""#),
    ] {
        pair.setup(Some(ROOT), &policy(id, "deny", actions, resources));
        pair.setup(Some(ROOT), &format!("ATTACH POLICY '{id}' TO USER ann"));
        pair.compare_all(id);
        pair.setup(Some(ROOT), &format!("DETACH POLICY '{id}' FROM USER ann"));
        pair.compare_all("detached again");
        assert!(pair.takes_short_way(ANN, ADD, &one), "after {id}");
    }
}

/// The check of the statement sees no field inside a value that comes as a
/// parameter, so the short way leaves such a value to the full executor.
#[test]
fn a_denied_field_inside_a_value_is_found() {
    let pair = Pair::with_users(PolicyEnforcementMode::PolicyOnly);
    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, home JSON, note TEXT)",
        r#"INSERT INTO notes (id, home, note) VALUES (1, {"size":1}, 'a')"#,
    ] {
        pair.setup(None, sql);
    }
    for sql in [
        policy("all", "allow", r#""select","insert","update""#, EVERYTHING).as_str(),
        "ATTACH POLICY 'all' TO USER ann",
        policy(
            "no_city",
            "deny",
            r#""insert","update""#,
            r#""column:*.city""#,
        )
        .as_str(),
    ] {
        pair.setup(Some(ROOT), sql);
    }
    let set = "UPDATE notes SET note = $1 WHERE id = $2";
    let insert = "INSERT INTO notes (id, home, note) VALUES ($1, $2, $3)";
    let text = |field: &str| Value::text(format!(r#"{{"{field}":"Lima"}}"#));
    let json = |field: &str| Value::Json(format!(r#"{{"{field}":"Lima"}}"#).into_bytes());
    let one = Value::Integer(1);

    assert!(pair.takes_short_way(ANN, set, &[text("size"), one.clone()]));
    pair.setup(Some(ROOT), "ATTACH POLICY 'no_city' TO USER ann");
    assert!(pair.takes_short_way(ANN, set, &[Value::text("b"), one.clone()]));

    let mut key = 10;
    for (field, open) in [("city", false), ("size", true)] {
        let check = |sql: &str, params: &[Value]| {
            let answer = pair.run(Some(ANN), sql, params);
            assert_eq!(answer.is_ok(), open, "{sql} {params:?}: {answer:?}");
        };
        check(set, &[text(field), one.clone()]);
        let set_json = "UPDATE notes SET home = $1 WHERE id = $2";
        check(set_json, &[json(field), one.clone()]);
        let literal = format!(r#"UPDATE notes SET note = '{{"{field}":"Lima"}}' WHERE id = 1"#);
        check(&literal, &[]);
        for (home, note) in [(json(field), Value::text("a")), (json("size"), text(field))] {
            key += 1;
            check(insert, &[Value::Integer(key), home, note]);
        }
        key += 1;
        let literal = format!(
            r#"INSERT INTO notes (id, home, note) VALUES ($1, $2, '{{"{field}":"Lima"}}')"#
        );
        check(&literal, &[Value::Integer(key), json("size")]);
    }
}

/// The plan is warm when the change comes, and the next statement counts it.
#[test]
fn a_change_of_rights_counts_on_the_next_write() {
    let one = [Value::Integer(1)];
    let changes: [&[&str]; 6] = [
        &["DETACH POLICY 'all' FROM USER ann"],
        &["DROP POLICY 'all'"],
        &["ALTER USER ann DISABLE"],
        &[
            "CREATE POLICY none ON t USING (id = 77)",
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        ],
        &["ALTER TABLE t ALTER COLUMN hidden SET MASKED WITH DEFAULT"],
        &["ALTER TABLE t ADD COLUMN later TEXT MASKED WITH DEFAULT"],
    ];
    for change in changes {
        let pair = Pair::with_users(PolicyEnforcementMode::PolicyOnly);
        pair.setup(
            Some(ROOT),
            &policy("all", "allow", r#""select","insert","update""#, EVERYTHING),
        );
        pair.setup(Some(ROOT), "ATTACH POLICY 'all' TO USER ann");
        // A new key each time, also for the statement after the change.
        let new = |id| [id, 1, 1].map(Value::Integer);
        for id in [60, 61] {
            assert!(pair.takes_short_way(ANN, ADD, &one), "before {change:?}");
            assert!(pair.takes_short_way(ANN, INSERT, &new(id)), "{change:?}");
        }
        for sql in change {
            pair.setup(Some(ROOT), sql);
        }
        if change[0].starts_with("ALTER USER") {
            // The login is checked before a statement gets here.
            pair.compare_all("disabled");
            continue;
        }
        for (sql, params) in [
            (ADD, one.to_vec()),
            (READ_HIDDEN, one.to_vec()),
            (INSERT, new(62).to_vec()),
        ] {
            assert!(
                !pair.takes_short_way(ANN, sql, &params),
                "after {change:?}: {sql}"
            );
        }
        pair.compare_all(change[0]);
    }
}

/// A client keeps the token of a prepared INSERT, and the server shares the
/// plan behind it between callers.
#[test]
fn a_prepared_insert_asks_for_the_rights_of_each_caller() {
    let pair = Pair::with_users(PolicyEnforcementMode::LegacyRbac);
    for sql in [
        "GRANT INSERT ON TABLE t TO root",
        "GRANT INSERT ON TABLE t TO ann",
        "GRANT SELECT ON TABLE t TO bob",
    ] {
        pair.setup(Some(ROOT), sql);
    }
    let runtime = &pair.0[0];
    let prepare = |caller| {
        with_snapshot_bundle(&bundle(caller), || {
            runtime
                .resolve_prepared_fast_insert_token(INSERT)
                .expect("token")
                .1
        })
    };
    let rows = || {
        let count = runtime.execute_query("SELECT id FROM t").expect("rows");
        count.result.records.len()
    };
    let token = prepare(ROOT);
    let send = |caller, id| {
        let values = [id, 1, 1].map(Value::Integer);
        with_snapshot_bundle(&bundle(caller), || {
            runtime.try_execute_prepared_fast_insert_token(&*token, &values)
        })
        .map(|answer| answer.expect("insert"))
    };
    // The full executor accepts both.
    for (caller, id) in [(ROOT, 20), (ANN, 21)] {
        let values = [id, 1, 1].map(Value::Integer);
        assert_eq!(pair.run(Some(caller), INSERT, &values).err(), None);
    }
    pair.setup(None, "DELETE FROM t WHERE id >= 20");
    assert_eq!(send(ROOT, 10), Some(1));
    assert_eq!(rows(), 3);
    assert_eq!(send(BOB, 11), None);
    // The key exists already, and bob does not learn it.
    assert_eq!(send(BOB, 10), None);
    assert_eq!(rows(), 3);
    assert_eq!(send(ANN, 12), Some(1));
    assert_eq!(rows(), 4);
    pair.setup(Some(ROOT), "REVOKE INSERT ON TABLE t FROM ann");
    assert_eq!(send(ANN, 13), None);
    assert_eq!(rows(), 4);
}

#[test]
fn a_caller_with_a_tenant_goes_to_the_full_executor() {
    let pair = Pair::with_users(PolicyEnforcementMode::LegacyRbac);
    for runtime in &pair.0 {
        let store = runtime.auth_store().expect("users");
        store
            .create_user_in_tenant(Some("acme"), "eve", "password", Role::Write)
            .expect("user");
    }
    let writes = |id| {
        [
            (ADD, vec![Value::Integer(1)]),
            (INSERT, [id, 1, 1].map(Value::Integer).to_vec()),
        ]
    };
    for (sql, params) in writes(60) {
        assert!(pair.takes_short_way(ANN, sql, &params), "{sql}");
    }

    // A user of a tenant, an unknown one, and a session inside a tenant.
    let of_tenant = SnapshotBundle {
        auth: Some(("eve".to_string(), Role::Write)),
        auth_principal: Some(UserId::scoped("acme", "eve")),
        tenant: Some("acme".to_string()),
        ..bundle(ANN)
    };
    let without_session_tenant = SnapshotBundle {
        tenant: None,
        ..of_tenant.clone()
    };
    let unknown = SnapshotBundle {
        auth_principal: None,
        ..bundle(ANN)
    };
    let inside = SnapshotBundle {
        tenant: Some("acme".to_string()),
        ..bundle(ANN)
    };
    let used = || FAST_PARAM_UPDATE_HITS.get() + fast_param_insert_test_counters().0;
    let before = used();
    for (number, caller) in [of_tenant, without_session_tenant, unknown, inside]
        .iter()
        .enumerate()
    {
        for (sql, params) in writes(70 + number as i64) {
            with_snapshot_bundle(caller, || pair.run(None, sql, &params)).ok();
        }
    }
    // The same through the statement.
    with_snapshot_bundle(&bundle(ROOT), || {
        for runtime in &pair.0 {
            runtime.execute_query("SET TENANT 'acme'").expect("tenant");
        }
        for (sql, params) in writes(80) {
            pair.run(None, sql, &params).ok();
        }
        for runtime in &pair.0 {
            runtime.execute_query("RESET TENANT").expect("tenant");
        }
    });
    assert_eq!(used(), before);
    pair.rows();
}

/// Calls `run` as another connection.
fn as_connection<T>(connection: u64, run: impl FnOnce() -> T) -> T {
    set_current_connection_id(connection);
    let result = run();
    set_current_connection_id(1);
    result
}

#[test]
fn an_open_transaction_keeps_its_rows_beside_the_short_way() {
    let one = [Value::Integer(1)];
    let row = "SELECT id, n, hidden FROM t WHERE id = 1";
    for level in ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"] {
        for (primary, saved) in [(false, false), (false, true), (true, false), (true, true)] {
            let directory = tempfile::tempdir().expect("directory");
            let pair = if primary {
                Pair::primaries(directory.path())
            } else {
                Pair::in_memory()
            };
            let pair = pair.add_users(PolicyEnforcementMode::LegacyRbac);
            if saved {
                for runtime in &pair.0 {
                    runtime.checkpoint().expect("checkpoint");
                }
            }
            set_current_connection_id(1);
            let what = format!("{level}, primary {primary}, saved {saved}");
            let old = pair.run(None, row, &[]).expect("row");

            // An older reader keeps the version that it has read.
            as_connection(2, || {
                pair.setup(None, &format!("BEGIN ISOLATION LEVEL {level}"));
                assert_eq!(pair.run(None, row, &[]).expect("row"), old);
            });
            for _ in 0..3 {
                assert!(pair.takes_short_way(ANN, ADD, &one), "{what}");
            }
            as_connection(2, || {
                let seen = pair.run(None, row, &[]).expect("row");
                assert_eq!(seen == old, level != "READ COMMITTED", "{what}: {seen}");
                // By the key, by a scan and in a count.
                let by_key = pair.run(None, "SELECT n FROM t WHERE id = 1", &[]);
                let by_scan = pair.run(None, "SELECT n FROM t WHERE hidden = 100", &[]);
                assert_eq!(by_key, by_scan, "{what}");
                let _ = pair.run(None, "SELECT COUNT(*) AS n FROM t", &[]);
                // Changing it now is a conflict for all but READ COMMITTED.
                let answer = pair.run(None, "UPDATE t SET n = 0 WHERE id = 1", &[]);
                let _ = answer.and_then(|_| pair.run(None, "COMMIT", &[]));
                let _ = pair.run(None, "ROLLBACK", &[]);
            });
            pair.rows();

            // A row that the other transaction has changed.
            as_connection(2, || {
                pair.setup(None, &format!("BEGIN ISOLATION LEVEL {level}"));
                pair.setup(None, "UPDATE t SET n = 500 WHERE id = 1");
            });
            assert!(!pair.takes_short_way(ANN, ADD, &one), "{what}");
            assert!(
                pair.takes_short_way(ANN, ADD, &[Value::Integer(2)]),
                "{what}: the other row is free"
            );
            as_connection(2, || pair.setup(None, "ROLLBACK"));
            assert!(pair.takes_short_way(ANN, ADD, &one), "{what}: rolled back");
            pair.rows();
        }
    }
}

#[test]
fn a_locked_row_makes_the_short_way_wait() {
    let runtime = Pair::in_memory().0[0].clone();
    as_connection(2, || {
        runtime.execute_query("BEGIN").expect("begin");
        // `SELECT … FOR UPDATE` comes over the PostgreSQL protocol only.
        let row = reddb_rql::modes::parse_multi("SELECT * FROM t WHERE id = 1").expect("query");
        runtime.select_for_update(&row, None, false).expect("lock");
    });
    let (done, is_done) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            set_current_connection_id(3);
            let answer = runtime.execute_query_with_params(ADD, &[Value::Integer(1)]);
            done.send(answer.map(|answer| (answer.affected_rows, answer.engine)))
                .expect("test waits");
        });
        let early = is_done.recv_timeout(std::time::Duration::from_millis(300));
        assert!(early.is_err(), "it did not wait: {early:?}");
        as_connection(2, || runtime.execute_query("COMMIT").expect("commit"));
        let answer = is_done
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the lock is free")
            .expect("update");
        assert_eq!(answer, (1, "runtime-dml-fast"));
    });
}

/// The replicas get the same record, and readers of changes the same event.
#[test]
fn a_primary_records_the_same_change() {
    let directory = tempfile::tempdir().expect("directory");
    let pair = Pair::primaries(directory.path());
    for runtime in &pair.0 {
        runtime.checkpoint().expect("checkpoint");
    }
    let changes = |runtime: &RedDBRuntime| {
        let primary = runtime.primary_replication().expect("primary");
        let records: Vec<String> = (primary.wal_buffer.read_since(0, usize::MAX).into_iter())
            .map(|(_, bytes)| {
                let record = crate::replication::cdc::ChangeRecord::decode(&bytes).expect("record");
                format!(
                    "{:?} {} {} {} {:?} {:?}",
                    record.operation,
                    record.collection,
                    record.entity_id,
                    record.entity_kind,
                    record.old_key,
                    record.entity_bytes.map(|bytes| bytes.len()),
                )
            })
            .collect();
        let events: Vec<String> = (runtime.cdc_poll(0, usize::MAX).into_iter())
            .map(|event| {
                format!(
                    "{:?} {} {}",
                    event.operation, event.collection, event.entity_id
                )
            })
            .collect();
        (records, events)
    };
    let (before, _) = changes(&pair.0[0]);
    for _ in 0..3 {
        assert!(pair.takes_short_way(ANN, ADD, &[Value::Integer(1)]));
    }
    let [short, long] = [&pair.0[0], &pair.0[1]].map(changes);
    assert_eq!(short, long);
    assert_eq!(short.0.len(), before.len() + 3, "one record per change");
}

/// Another writer replaces the row after the short way has read it. The short
/// way then leaves everything as it is, and the full executor decides.
#[test]
fn a_row_that_was_replaced_since_the_read_is_not_overwritten() {
    for (primary, saved) in [(false, false), (false, true), (true, false)] {
        let what = format!("primary {primary}, saved {saved}");
        let directory = tempfile::tempdir().expect("directory");
        let mut options = RedDBOptions::persistent(directory.path().join("replaced.rdb"));
        if primary {
            options = options.with_replication(ReplicationConfig::primary());
        }
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
            "INSERT INTO t (id, n) VALUES (1, 10)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let manager = runtime.db().store().get_collection("t").expect("table");
        let id = manager.query_all(|_| true)[0].id;
        if saved {
            runtime.checkpoint().expect("checkpoint");
            assert!(manager.get_with(id, |_| ()).is_none(), "the row is on disk");
        }
        let mark = move |manager: &crate::storage::SegmentManager, xid| {
            let mut row = manager.try_get(id, usize::MAX).expect("read").expect("row");
            row.set_xmax(xid);
            manager.update(row).expect("mark");
        };
        let other = runtime.snapshot_manager().begin_in("t");
        let writer = manager.clone();
        super::FAST_UPDATE_READ.set(Some(Box::new(move || mark(&writer, other))));
        let update = || runtime.try_fast_param_update(ADD, &[Value::Integer(1)]);
        let before = runtime.primary_logical_head_lsn();
        assert!(update().is_none(), "{what}: the short way overwrote it");
        let versions = manager.query_all(|_| true);
        assert_eq!(versions.len(), 1, "{what}");
        assert_eq!(versions[0].xmax, other, "{what}: the other mark stays");
        assert_eq!(runtime.primary_logical_head_lsn(), before, "{what}");

        // The other writer gives up.
        mark(&manager, 0);
        runtime.snapshot_manager().rollback(other);
        let answer = update().expect("the short way").expect("update");
        assert_eq!(answer.affected_rows, 1, "{what}");
        let rows = runtime.execute_query("SELECT n FROM t").expect("rows");
        assert_eq!(rows.result.records.len(), 1, "{what}");
        let n = rows.result.records[0].get("n").cloned();
        assert_eq!(n, Some(Value::Integer(11)), "{what}");
        let records = runtime.primary_logical_head_lsn() - before;
        assert_eq!(records, u64::from(primary), "{what}");
    }
}
