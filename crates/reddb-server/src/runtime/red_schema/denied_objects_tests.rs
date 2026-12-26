//! What the lists under `red.*` show a user who may do everything but is denied
//! some objects or columns.

use super::*;
use crate::auth::store::{AuthStore, PrincipalRef};
use crate::auth::{AuthConfig, Role, UserId};
use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};

type User = (&'static str, Option<&'static str>, Role);

const ROOT: User = ("root", None, Role::Admin);
const LIMITED: User = ("limited", None, Role::Admin);
const CHIEF: User = ("chief", Some("acme"), Role::Admin);
const CLERK: User = ("clerk", Some("acme"), Role::Write);

const LISTS: &[&str] = &[
    "red.collections",
    "red.documents",
    "red.graphs",
    "red.hypertable_chunks",
    "red.indices",
    "red.kv",
    "red.materialized_views",
    "red.queue_pending",
    "red.queues",
    "red.retention",
    "red.show_indexes",
    "red.sketches",
    "red.stats",
    "red.subscriptions",
    "red.tables",
    "red.timeseries",
    "red.timeseries_writes",
    "red.vectors",
    "red.versioned",
];

fn setup() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for name in ["hid", "open"] {
        for sql in [
            format!("CREATE TABLE {name}_rows (id INT, word TEXT)"),
            format!("INSERT INTO {name}_rows (id, word) VALUES (1, 'x')"),
            format!("CREATE INDEX {name}_index ON {name}_rows (word) USING BTREE"),
            format!("CREATE DOCUMENT {name}_docs"),
            format!("CREATE VECTOR {name}_vectors DIM 3 METRIC cosine"),
            format!("CREATE QUEUE {name}_queue"),
            format!("CREATE KV {name}_kv"),
            format!("CREATE HLL {name}_hll"),
            format!("CREATE TIMESERIES {name}_points"),
            format!(
                "INSERT INTO {name}_points (metric, value, tags) VALUES ('{name}_metric', 1.0, '{{\"{name}_tag\":\"{name}_place\"}}')"
            ),
            format!(
                "INSERT INTO {name}_graph NODE (label, word) VALUES ('{name}_label', 'x')"
            ),
        ] {
            runtime.execute_query(&sql).expect(&sql);
        }
        write_old_series_list(&runtime, name);
    }
    runtime
}

/// Files of older versions still have a list of the series of each tag.
fn write_old_series_list(runtime: &RedDBRuntime, name: &str) {
    const LIST: &str = "red.timeseries.tag_index";
    let text = |end: &str| Value::text(format!("{name}_{end}"));
    let fields = std::collections::HashMap::from([
        ("collection".to_string(), text("points")),
        ("tag_key".to_string(), text("tag")),
        ("tag_value".to_string(), text("place")),
        (
            "series_ids".to_string(),
            Value::Array(vec![Value::UnsignedInteger(0)]),
        ),
    ]);
    let store = runtime.db().store();
    let _ = store.get_or_create_collection(LIST);
    store
        .insert_auto(
            LIST,
            crate::storage::UnifiedEntity::new(
                crate::storage::EntityId::new(0),
                crate::storage::EntityKind::TableRow {
                    table: Arc::from(LIST),
                    row_id: 0,
                },
                crate::storage::EntityData::Row(crate::storage::RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(fields)),
                    schema: None,
                }),
            ),
        )
        .expect("old list of series");
}

/// Every user may do everything, except what `denied` names.
fn install_users(runtime: &RedDBRuntime, denied: &[&str]) {
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    for user in [ROOT, LIMITED, CHIEF, CLERK] {
        let (name, tenant, role) = user;
        auth.create_user_in_tenant(tenant, name, "password", role)
            .expect("user");
        let mut statements =
            vec![r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#.to_string()];
        if name != "root" {
            statements.extend(denied.iter().map(|resource| {
                format!(r#"{{"effect":"deny","actions":["*"],"resources":["{resource}"]}}"#)
            }));
        }
        let policy = format!(
            r#"{{"id":"p_{name}","version":1,"statements":[{}]}}"#,
            statements.join(",")
        );
        auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("install policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(tenant, name)),
            &format!("p_{name}"),
        )
        .expect("attach policy");
    }
    runtime.set_auth_store(auth);
}

/// Do `work` as this user.
fn act<T>((name, tenant, role): User, work: impl FnOnce() -> T) -> T {
    let bundle = SnapshotBundle {
        anonymous: false,
        snapshot: None,
        auth: Some((name.to_string(), role)),
        auth_principal: Some(UserId::from_parts(tenant, name)),
        tenant: tenant.map(str::to_string),
        peer: crate::runtime::execution_context::RequestPeer::Unknown,
    };
    with_snapshot_bundle(&bundle, work)
}

/// The answer as text, or the refusal.
fn run(runtime: &RedDBRuntime, user: User, statement: &str) -> Result<String, String> {
    let result =
        act(user, || runtime.execute_query(statement)).map_err(|error| error.to_string())?;
    let mut values = Vec::new();
    for record in &result.result.records {
        for column in record.column_names() {
            match record.get(&column) {
                Some(Value::Json(json)) => values.push(String::from_utf8_lossy(json).into_owned()),
                Some(value) => values.push(value.to_string()),
                None => {}
            }
        }
    }
    Ok(values.join(" "))
}

#[test]
fn lists_leave_out_denied_objects() {
    let runtime = setup();
    install_users(&runtime, &["table:hid_*", "queue:hid_*"]);
    let mut shown = 0;
    for list in LISTS {
        let statement = format!("SELECT * FROM {list}");
        let all = run(&runtime, ROOT, &statement).expect(list);
        shown += usize::from(all.contains("hid_"));
        for user in [LIMITED, CHIEF, CLERK] {
            let answer = run(&runtime, user, &statement).unwrap_or_default();
            assert!(!answer.contains("hid_"), "{list}, {}: {answer}", user.0);
        }
        // The list still has the objects that nobody denies.
        let part = run(&runtime, LIMITED, &statement).expect(list);
        assert_eq!(
            all.contains("open_"),
            part.contains("open_"),
            "{list}: {part}"
        );
    }
    assert!(shown >= 12, "only {shown} lists showed the objects to root");
}

#[test]
fn a_queue_goes_with_the_table_whose_events_it_takes() {
    let runtime = setup();
    for sql in [
        "ALTER TABLE hid_rows ENABLE EVENTS TO news_of_hid",
        "ALTER TABLE open_rows ENABLE EVENTS TO news_of_open",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    install_users(&runtime, &["table:hid_*", "queue:hid_*"]);
    for list in ["red.collections", "red.queues", "red.stats"] {
        let statement = format!("SELECT * FROM {list}");
        let all = run(&runtime, ROOT, &statement).expect(list);
        assert!(all.contains("news_of_hid"), "{list}: {all}");
        let answer = run(&runtime, LIMITED, &statement).expect(list);
        assert!(!answer.contains("news_of_hid"), "{list}: {answer}");
        assert!(answer.contains("news_of_open"), "{list}: {answer}");
    }
    let one = "SELECT * FROM red.collections WHERE name = 'news_of_hid'";
    assert_eq!(run(&runtime, LIMITED, one).expect(one), "");
    // The right to the queue is its own.
    run(&runtime, LIMITED, "QUEUE LEN news_of_hid").expect("length");
}

#[test]
fn a_denied_list_is_closed_under_both_names() {
    for denied in [
        "table:red.control_events",
        "table:red.*",
        "table:__red_schema_control_events",
        "collection:red.control_events",
        "collection:__red_schema_control_events",
    ] {
        let runtime = setup();
        install_users(&runtime, &[denied]);
        for statement in [
            "SELECT * FROM red.control_events",
            "SELECT * FROM RED.CONTROL_EVENTS",
            "SELECT COUNT(*) AS n FROM red.control_events",
            "SELECT * FROM __red_schema_control_events",
            "SELECT * FROM __RED_SCHEMA_CONTROL_EVENTS",
            "SELECT * FROM \"red\".\"control_events\"",
            "SELECT * FROM \"red.control_events\"",
            "WITH a AS (SELECT * FROM red.control_events) SELECT * FROM a",
            "SELECT * FROM (SELECT * FROM red.control_events) a",
        ] {
            run(&runtime, ROOT, statement).expect(statement);
            for user in [LIMITED, CHIEF, CLERK] {
                let refusal = run(&runtime, user, statement);
                assert!(refusal.is_err(), "{denied}, {}: {statement}", user.0);
            }
        }
        // Everything else stays open.
        run(&runtime, LIMITED, "SELECT * FROM open_rows").expect("another table");
    }
}

#[test]
fn a_denied_column_of_a_list_is_refused_as_in_a_table() {
    let runtime = setup();
    for sql in [
        "CREATE TABLE people (username TEXT, role TEXT)",
        "INSERT INTO people (username, role) VALUES ('ana', 'write')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    for (list, denied) in [
        ("people", "column:people.role"),
        ("red.users", "column:red.users.role"),
        ("red.users", "column:__red_schema_users.role"),
        ("red.users", "column:red.users.*"),
        ("red.users", "column:*.role"),
        ("__red_schema_users", "column:red.users.role"),
        ("\"red\".\"users\"", "column:red.users.role"),
        ("\"red.users\"", "column:__red_schema_users.role"),
    ] {
        install_users(&runtime, &[denied]);
        let some = !denied.ends_with(".*");
        for (statement, allowed) in [
            ("SELECT * FROM LIST", false),
            ("SELECT * FROM LIST u", false),
            ("SELECT * FROM LIST LIMIT 0", false),
            ("SELECT * FROM (SELECT * FROM LIST) a", false),
            ("SELECT username FROM (SELECT * FROM LIST) a", false),
            ("WITH a AS (SELECT * FROM LIST) SELECT * FROM a", false),
            ("SELECT role FROM LIST", false),
            ("SELECT u.role AS x FROM LIST u", false),
            ("SELECT UPPER(role) AS x FROM LIST", false),
            ("SELECT username FROM LIST WHERE role = 'write'", false),
            ("SELECT username FROM LIST ORDER BY role", false),
            ("SELECT username FROM LIST", some),
            (
                "SELECT u.username FROM LIST u WHERE u.username = 'ana'",
                some,
            ),
            ("SELECT COUNT(*) AS n FROM LIST", some),
            ("SELECT DISTINCT * FROM LIST", false),
            ("SELECT DISTINCT username FROM LIST", some),
            ("SELECT MAX(role) AS x FROM LIST", false),
            ("SELECT role, COUNT(*) AS n FROM LIST GROUP BY role", false),
        ] {
            let statement = statement.replace("LIST", list);
            run(&runtime, ROOT, &statement).expect(&statement);
            for user in [LIMITED, CHIEF, CLERK] {
                let answer = run(&runtime, user, &statement);
                let name = user.0;
                assert_eq!(
                    answer.is_ok(),
                    allowed,
                    "{denied}, {name}: {statement}: {answer:?}"
                );
            }
        }
        // It closes no other list.
        if denied != "column:*.role" {
            run(&runtime, LIMITED, "SELECT * FROM red.collections").expect("another list");
        }
    }
}

#[test]
fn counts_do_not_tell_of_denied_objects() {
    let runtime = setup();
    install_users(&runtime, &["table:hid_*", "queue:hid_*"]);
    let lists = ["red.collections", "red.tables", "red.indices", "red.stats"];
    for list in lists {
        let statement = format!("SELECT * FROM {list}");
        let rows = |user| {
            act(user, || runtime.execute_query(&statement))
                .expect(list)
                .result
                .records
                .len()
        };
        assert!(rows(LIMITED) < rows(ROOT), "{list}");
        for user in [ROOT, LIMITED] {
            let count = format!("SELECT COUNT(*) AS n FROM ({statement}) a");
            let counted = run(&runtime, user, &count).expect(list);
            assert_eq!(counted, rows(user).to_string(), "{list}, {}", user.0);
            let count = format!("SELECT COUNT(*) AS n FROM {list}");
            let counted = run(&runtime, user, &count).expect(list);
            assert_eq!(counted, rows(user).to_string(), "{list}, {}", user.0);
        }
    }
}

#[test]
fn the_catalog_without_sql_follows_the_same_rule() {
    let runtime = setup();
    install_users(&runtime, &["table:hid_*", "queue:hid_*"]);
    for (user, all) in [(ROOT, true), (LIMITED, false), (CHIEF, false)] {
        let catalog = act(user, || runtime.catalog_for_caller());
        let names: Vec<&str> = catalog
            .collections
            .iter()
            .map(|collection| collection.name.as_str())
            .collect();
        assert_eq!(names.contains(&"hid_rows"), all, "{}: {names:?}", user.0);
        assert!(names.contains(&"open_rows"), "{}: {names:?}", user.0);
        assert_eq!(
            catalog.summary.stats_by_collection.contains_key("hid_rows"),
            all,
            "{}",
            user.0
        );
        assert_eq!(
            act(user, || runtime.caller_may_see_layout()),
            all,
            "{}",
            user.0
        );
        let indexes = act(user, || runtime.indexes_for_caller()).expect("indexes");
        assert_eq!(
            format!("{indexes:?}").contains("hid_index"),
            all,
            "{}",
            user.0
        );
    }
}

#[test]
fn the_lists_of_series_need_every_time_series() {
    for denied in [
        "table:hid_*",
        "column:hid_points.tags.hid_tag",
        "column:*.hid_tag",
        "column:hid_points.metric",
    ] {
        let runtime = setup();
        install_users(&runtime, &[denied]);
        for list in [
            "red.timeseries.series",
            "red.timeseries.tag_index",
            "red_timeseries_series",
        ] {
            let statement = format!("SELECT * FROM {list}");
            let all = run(&runtime, ROOT, &statement).expect(list);
            assert!(all.contains("hid_"), "{list}: {all}");
            for user in [LIMITED, CHIEF, CLERK] {
                let refusal = run(&runtime, user, &statement).expect_err(list);
                assert!(refusal.contains("permission denied"), "{list}: {refusal}");
                assert!(!refusal.contains("hid_"), "{list}: {refusal}");
            }
        }
        for search in ["SEARCH TEXT 'hid_metric'", "SEARCH CONTEXT 'hid_metric'"] {
            let answer = run(&runtime, LIMITED, search).unwrap_or_default();
            assert!(
                !answer.contains("hid_place"),
                "{denied}: {search}: {answer}"
            );
        }
    }
}

#[test]
fn the_lists_of_series_stay_open_without_a_denial() {
    let runtime = setup();
    install_users(&runtime, &["table:other"]);
    for list in ["red.timeseries.series", "red.timeseries.tag_index"] {
        let answer = run(&runtime, LIMITED, &format!("SELECT * FROM {list}")).expect(list);
        assert!(answer.contains("open_points"), "{list}: {answer}");
    }
}

#[test]
fn lists_leave_out_denied_labels() {
    let runtime = setup();
    install_users(&runtime, &["column:hid_graph.label"]);
    for list in ["red.graphs", "red.stats"] {
        let statement = format!("SELECT * FROM {list}");
        let all = run(&runtime, ROOT, &statement).expect(list);
        assert!(all.contains("hid_label"), "{list}: {all}");
        for user in [LIMITED, CHIEF] {
            let answer = run(&runtime, user, &statement).expect(list);
            assert!(!answer.contains("hid_label"), "{list}: {answer}");
            assert!(answer.contains("open_label"), "{list}: {answer}");
        }
    }
}

/// The most common values of a column, in both places that have them.
const VALUES: [&str; 7] = [
    "SELECT * FROM red.stats",
    "SELECT * FROM __red_schema_stats",
    "SELECT value FROM red.stats WHERE collection = 'secrets'",
    "SHOW STATS",
    "SHOW STATS secrets",
    "SELECT * FROM red.query.stats_catalog",
    "SELECT * FROM red_stats",
];

fn setup_values() -> RedDBRuntime {
    let runtime = setup();
    for sql in [
        "CREATE TABLE secrets (id INT, word TEXT, home JSON)",
        "INSERT INTO secrets (id, word, home) VALUES (1, 'MARKWORD', {\"city\":\"MARKCITY\"})",
        "INSERT INTO secrets (id, word, home) VALUES (2, 'MARKWORD', {\"city\":\"MARKCITY\"})",
        "CREATE DOCUMENT papers",
        "INSERT INTO papers DOCUMENT VALUES ({\"n\":1,\"word\":\"MARKPAPER\"})",
        "CREATE TABLE other (word TEXT)",
        "INSERT INTO other (word) VALUES ('MARKOTHER')",
        "ANALYZE secrets",
        "ANALYZE other",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

#[test]
fn statistics_show_no_values_that_a_policy_denies() {
    for (denied, marks, open) in [
        (
            &["column:secrets.word", "column:papers.word"][..],
            &["MARKWORD", "MARKPAPER"][..],
            true,
        ),
        (&["column:*.word"], &["MARKWORD", "MARKPAPER"], false),
        (&["column:secrets.home.city"], &["MARKCITY"], true),
        (
            &["table:secrets", "table:papers"],
            &["MARKWORD", "MARKPAPER"],
            true,
        ),
    ] {
        let runtime = setup_values();
        install_users(&runtime, denied);
        for statement in VALUES {
            run(&runtime, ROOT, statement).expect(statement);
            for user in [LIMITED, CHIEF, CLERK] {
                let answer = run(&runtime, user, statement).unwrap_or_default();
                assert!(
                    !marks.iter().any(|mark| answer.contains(mark)),
                    "{denied:?}, {}: {statement}: {answer}",
                    user.0
                );
            }
        }
        let all = run(&runtime, ROOT, "SELECT * FROM red.stats").expect("all");
        for mark in ["MARKWORD", "MARKPAPER", "MARKOTHER"] {
            assert!(all.contains(mark), "{mark}: {all}");
        }
        let part = run(&runtime, LIMITED, "SELECT * FROM red.stats").expect("part");
        assert_eq!(part.contains("MARKOTHER"), open, "{denied:?}: {part}");
        // The numbers stay.
        if !denied.contains(&"table:secrets") {
            let numbers = run(&runtime, LIMITED, "SHOW STATS secrets").expect("numbers");
            for metric in ["null_count", "distinct_count", "row_count"] {
                assert!(numbers.contains(metric), "{metric}: {numbers}");
            }
        }
    }
}

#[test]
fn statistics_show_no_values_where_a_row_policy_applies() {
    let runtime = setup_values();
    for sql in [
        "CREATE POLICY one_row ON secrets FOR SELECT USING (id = 9)",
        "ALTER TABLE secrets ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    install_users(&runtime, &[]);
    for statement in VALUES {
        for user in [ROOT, LIMITED, CHIEF, CLERK] {
            let answer = run(&runtime, user, statement).unwrap_or_default();
            assert!(
                !answer.contains("MARKWORD"),
                "{}: {statement}: {answer}",
                user.0
            );
        }
    }
    let answer = run(&runtime, ROOT, "SELECT * FROM red.stats").expect("statistics");
    assert!(answer.contains("MARKOTHER"), "{answer}");
}

#[test]
fn the_stored_lists_of_names_need_every_collection() {
    let runtime = setup();
    install_users(&runtime, &["table:hid_*", "queue:hid_*"]);
    for list in [
        "red.index.registry",
        "red.queue.meta",
        "red_timeseries_meta",
    ] {
        let statement = format!("SELECT * FROM {list}");
        run(&runtime, ROOT, &statement).expect(list);
        let refusal = run(&runtime, LIMITED, &statement).expect_err(list);
        assert!(refusal.contains("permission denied"), "{list}: {refusal}");
        assert!(!refusal.contains("hid_"), "{list}: {refusal}");
    }
}
