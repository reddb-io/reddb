//! Fixed conformance corpus for IAM column policy enforcement.

use std::collections::BTreeSet;
use std::sync::Arc;

use reddb::auth::policies::Policy;
use reddb::auth::store::PrincipalRef;
use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::runtime::mvcc::{clear_current_tenant, set_current_tenant};
use reddb::{RedDBError, RedDBRuntime};

use crate::support::{as_user, exec_ok as exec, in_memory_runtime};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Model {
    Relational,
    Document,
    Vector,
    Graph,
    Timeseries,
}

#[derive(Debug, Clone, Copy)]
enum Fixture {
    Users,
    UsersJoinOrders,
    Accounts,
    Orders,
    TenantEvents,
    Docs,
    Embeddings,
    SocialGraph,
    Metrics,
}

#[derive(Debug, Clone, Copy)]
enum Principal {
    PlatformAlice,
    TenantAlice(&'static str),
}

#[derive(Debug, Clone, Copy)]
enum Expected {
    Allow,
    Deny(&'static str),
}

#[derive(Debug, Clone, Copy)]
struct Case {
    name: &'static str,
    model: Model,
    action: &'static str,
    path: &'static str,
    fixture: Fixture,
    principal: Principal,
    statements: &'static str,
    sql: &'static str,
    expected: Expected,
}

const fn case(
    name: &'static str,
    model: Model,
    action: &'static str,
    path: &'static str,
    fixture: Fixture,
    statements: &'static str,
    sql: &'static str,
    expected: Expected,
) -> Case {
    Case {
        name,
        model,
        action,
        path,
        fixture,
        principal: Principal::PlatformAlice,
        statements,
        sql,
        expected,
    }
}

const fn tenant_case(
    name: &'static str,
    model: Model,
    action: &'static str,
    path: &'static str,
    fixture: Fixture,
    tenant: &'static str,
    statements: &'static str,
    sql: &'static str,
    expected: Expected,
) -> Case {
    Case {
        name,
        model,
        action,
        path,
        fixture,
        principal: Principal::TenantAlice(tenant),
        statements,
        sql,
        expected,
    }
}

fn setup_fixture(rt: &RedDBRuntime, fixture: Fixture) {
    let sqls: &[&str] = match fixture {
        Fixture::Users => &[
            "CREATE TABLE users (id INT, name TEXT, email TEXT)",
            "INSERT INTO users (id, name, email) VALUES (1, 'Ada', 'a@example.com')",
        ],
        Fixture::UsersJoinOrders => &[
            "CREATE TABLE users (id INT, name TEXT, email TEXT)",
            "CREATE TABLE orders (id INT, user_id INT, total INT)",
            "INSERT INTO users (id, name, email) VALUES (1, 'Ada', 'a@example.com')",
            "INSERT INTO orders (id, user_id, total) VALUES (10, 1, 42)",
        ],
        Fixture::Accounts => &[
            "CREATE TABLE accounts (id INT, status TEXT, secret TEXT)",
            "INSERT INTO accounts (id, status, secret) VALUES (1, 'old', 's1')",
        ],
        Fixture::Orders => &["CREATE TABLE orders (id INT, public TEXT, note TEXT, secret TEXT)"],
        Fixture::TenantEvents => &["CREATE TABLE events (id INT, tenant_id TEXT) TENANT BY (tenant_id)"],
        Fixture::Docs => &[r#"INSERT INTO docs DOCUMENT VALUES ({"public":"ok","secret":"no","nested":{"public":"yes","secret":"hidden"}})"#],
        Fixture::Embeddings => &["INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'secret')"],
        Fixture::SocialGraph => &["INSERT INTO social NODE (label, name, secret) VALUES ('User', 'alice', 'pii')"],
        Fixture::Metrics => &[
            "CREATE TIMESERIES metrics RETENTION 7 d",
            "INSERT INTO metrics (metric, value, tags, timestamp) VALUES ('cpu', 50.0, {tenant: 'acme', host: 'a1'}, 1704067200000000000)",
        ],
    };
    for sql in sqls {
        exec(rt, sql);
    }
}

fn assert_error_names_resource(case: &Case, resource: &str, err: RedDBError) {
    let msg = err.to_string();
    let ok = msg.contains(resource)
        || resource
            .strip_prefix("column:")
            .is_some_and(|col| msg.contains(col));
    assert!(
        ok,
        "case `{}` expected denial for {resource}; got {msg}",
        case.name
    );
}

fn assert_case(idx: usize, case: &Case) {
    let rt = in_memory_runtime();
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store.create_user("admin", "p", Role::Admin).expect("admin");
    store.create_user("alice", "p", Role::Write).expect("alice");
    rt.set_auth_store(Arc::clone(&store));
    setup_fixture(&rt, case.fixture);

    let id = format!("conformance-{idx}");
    let body = format!(
        r#"{{"id":"{id}","version":1,"statements":{}}}"#,
        case.statements
    );
    store
        .put_policy(Policy::from_json_str(&body).expect("policy"))
        .expect("put");
    let user = match case.principal {
        Principal::PlatformAlice => UserId::platform("alice"),
        Principal::TenantAlice(t) => UserId::from_parts(Some(t), "alice"),
    };
    store
        .attach_policy(PrincipalRef::User(user), &id)
        .expect("attach");

    let res = match case.principal {
        Principal::PlatformAlice => as_user("alice", Role::Write, || rt.execute_query(case.sql)),
        Principal::TenantAlice(t) => {
            set_current_tenant(t.to_string());
            let out = as_user("alice", Role::Write, || rt.execute_query(case.sql));
            clear_current_tenant();
            out
        }
    };
    match (case.expected, res) {
        (Expected::Allow, Ok(_)) => {}
        (Expected::Allow, Err(e)) => {
            panic!("case `{}` should allow `{}`: {e:?}", case.name, case.sql)
        }
        (Expected::Deny(res), Ok(ok)) => {
            panic!("case `{}` should deny {res}: got {ok:?}", case.name)
        }
        (Expected::Deny(res), Err(e)) => assert_error_names_resource(case, res, e),
    }
}

const USERS_DENY_EMAIL: &str = r#"[{"effect":"allow","actions":["select"],"resources":["table:users"]},{"effect":"deny","actions":["select"],"resources":["column:users.email"]}]"#;
const JOIN_DENY_EMAIL: &str = r#"[{"effect":"allow","actions":["select"],"resources":["database:*"]},{"effect":"allow","actions":["select"],"resources":["table:users"]},{"effect":"allow","actions":["select"],"resources":["table:orders"]},{"effect":"deny","actions":["select"],"resources":["column:users.email"]}]"#;
const DOCS_DENY_SECRETS: &str = r#"[{"effect":"allow","actions":["select"],"resources":["table:docs"]},{"effect":"deny","actions":["select"],"resources":["column:docs.body.secret"]},{"effect":"deny","actions":["select"],"resources":["column:docs.body.nested.secret"]}]"#;
const ACCOUNTS_UPD_ALLOW: &str =
    r#"[{"effect":"allow","actions":["select","update"],"resources":["table:accounts"]}]"#;
const ACCOUNTS_UPD_DENY: &str = r#"[{"effect":"allow","actions":["select","update"],"resources":["table:accounts"]},{"effect":"deny","actions":["update"],"resources":["column:accounts.secret"]}]"#;
const ORDERS_INS_DENY: &str = r#"[{"effect":"allow","actions":["insert"],"resources":["table:orders"]},{"effect":"deny","actions":["insert"],"resources":["column:orders.secret"]}]"#;
const GRAPH_DENY_SECRET: &str = r#"[{"effect":"allow","actions":["select"],"resources":["table:graph"]},{"effect":"deny","actions":["select"],"resources":["column:graph.secret"]}]"#;
const METRICS_DENY_TAGS: &str = r#"[{"effect":"allow","actions":["select"],"resources":["table:metrics"]},{"effect":"deny","actions":["select"],"resources":["column:metrics.tags"]}]"#;

const CORPUS: &[Case] = &[
    case("relational-id-projection-allowed", Model::Relational, "select", "users.id", Fixture::Users, USERS_DENY_EMAIL, "SELECT id FROM users", Expected::Allow),
    case("relational-name-projection-allowed", Model::Relational, "select", "users.name", Fixture::Users, USERS_DENY_EMAIL, "SELECT name FROM users", Expected::Allow),
    case("relational-explicit-email-denied", Model::Relational, "select", "users.email", Fixture::Users, USERS_DENY_EMAIL, "SELECT email FROM users", Expected::Deny("column:users.email")),
    case("relational-wildcard-sees-denied-email", Model::Relational, "select", "users.*", Fixture::Users, USERS_DENY_EMAIL, "SELECT * FROM users", Expected::Deny("column:users.email")),
    case("relational-column-allow-without-table-denied", Model::Relational, "select", "users.id", Fixture::Users, r#"[{"effect":"allow","actions":["select"],"resources":["column:users.id"]}]"#, "SELECT id FROM users", Expected::Deny("table:users")),
    case("relational-join-safe-columns-allowed", Model::Relational, "select", "users.name + orders.total", Fixture::UsersJoinOrders, JOIN_DENY_EMAIL, "FROM users u JOIN orders o ON u.id = o.user_id RETURN u.name, o.total", Expected::Allow),
    case("relational-correlated-outer-column-denied", Model::Relational, "select", "users.email", Fixture::UsersJoinOrders, JOIN_DENY_EMAIL, "SELECT u.name, (SELECT COUNT(*) FROM orders o WHERE o.user_id::text = u.email) AS matched FROM users u", Expected::Deny("column:users.email")),
    case("relational-correlated-inner-column-denied", Model::Relational, "select", "users.email", Fixture::UsersJoinOrders, JOIN_DENY_EMAIL, "SELECT o.total, (SELECT COUNT(*) FROM users u WHERE u.id = o.user_id AND u.email IS NOT NULL) AS matched FROM orders o", Expected::Deny("column:users.email")),
    case("relational-join-denied-aliased-email", Model::Relational, "select", "users.email", Fixture::UsersJoinOrders, JOIN_DENY_EMAIL, "FROM users u JOIN orders o ON u.id = o.user_id RETURN u.email, o.total", Expected::Deny("column:users.email")),
    case("document-public-path-allowed", Model::Document, "select", "docs.body.public", Fixture::Docs, DOCS_DENY_SECRETS, "SELECT body.public FROM docs", Expected::Allow),
    case("document-secret-path-denied", Model::Document, "select", "docs.body.secret", Fixture::Docs, DOCS_DENY_SECRETS, "SELECT body.secret FROM docs", Expected::Deny("column:docs.body.secret")),
    case("document-nested-public-path-allowed", Model::Document, "select", "docs.body.nested.public", Fixture::Docs, DOCS_DENY_SECRETS, "SELECT body.nested.public FROM docs", Expected::Allow),
    case("document-nested-secret-path-denied", Model::Document, "select", "docs.body.nested.secret", Fixture::Docs, DOCS_DENY_SECRETS, "SELECT body.nested.secret FROM docs", Expected::Deny("column:docs.body.nested.secret")),
    case("document-base-body-column-denied", Model::Document, "select", "docs.body", Fixture::Docs, r#"[{"effect":"allow","actions":["select"],"resources":["table:docs"]},{"effect":"deny","actions":["select"],"resources":["column:docs.body"]}]"#, "SELECT body FROM docs", Expected::Deny("column:docs.body")),
    case("document-wildcard-column-denied", Model::Document, "select", "docs.*", Fixture::Docs, r#"[{"effect":"allow","actions":["select"],"resources":["table:docs"]},{"effect":"deny","actions":["select"],"resources":["column:docs.*"]}]"#, "SELECT * FROM docs", Expected::Deny("column:docs.*")),
    case("update-status-allowed", Model::Relational, "update", "accounts.status", Fixture::Accounts, ACCOUNTS_UPD_ALLOW, "UPDATE accounts SET status = 'active' WHERE id = 1", Expected::Allow),
    case("update-id-allowed", Model::Relational, "update", "accounts.id", Fixture::Accounts, ACCOUNTS_UPD_ALLOW, "UPDATE accounts SET id = 2 WHERE id = 1", Expected::Allow),
    case("update-secret-denied", Model::Relational, "update", "accounts.secret", Fixture::Accounts, ACCOUNTS_UPD_DENY, "UPDATE accounts SET secret = 's2' WHERE id = 1", Expected::Deny("column:accounts.secret")),
    case("update-mixed-set-denied", Model::Relational, "update", "accounts.status + accounts.secret", Fixture::Accounts, ACCOUNTS_UPD_DENY, "UPDATE accounts SET status = 'active', secret = 's2' WHERE id = 1", Expected::Deny("column:accounts.secret")),
    case("update-column-allow-without-table-denied", Model::Relational, "update", "accounts.status", Fixture::Accounts, r#"[{"effect":"allow","actions":["update"],"resources":["column:accounts.status"]}]"#, "UPDATE accounts SET status = 'active' WHERE id = 1", Expected::Deny("table:accounts")),
    case("insert-public-note-allowed", Model::Relational, "insert", "orders.id + orders.note", Fixture::Orders, ORDERS_INS_DENY, "INSERT INTO orders (id, note) VALUES (1, 'ok')", Expected::Allow),
    case("insert-public-column-allowed", Model::Relational, "insert", "orders.public", Fixture::Orders, ORDERS_INS_DENY, "INSERT INTO orders (id, public) VALUES (1, 'ok')", Expected::Allow),
    case("insert-secret-column-denied", Model::Relational, "insert", "orders.secret", Fixture::Orders, ORDERS_INS_DENY, "INSERT INTO orders (id, secret) VALUES (1, 'nope')", Expected::Deny("column:orders.secret")),
    case("insert-mixed-column-list-denied", Model::Relational, "insert", "orders.public + orders.secret", Fixture::Orders, ORDERS_INS_DENY, "INSERT INTO orders (id, public, secret) VALUES (1, 'ok', 'nope')", Expected::Deny("column:orders.secret")),
    case("insert-multi-row-allowed", Model::Relational, "insert", "orders.id + orders.note", Fixture::Orders, ORDERS_INS_DENY, "INSERT INTO orders (id, note) VALUES (1, 'a'), (2, 'b')", Expected::Allow),
    case("insert-column-allow-without-table-denied", Model::Relational, "insert", "orders.id", Fixture::Orders, r#"[{"effect":"allow","actions":["insert"],"resources":["column:orders.id"]}]"#, "INSERT INTO orders (id) VALUES (1)", Expected::Deny("table:orders")),
    tenant_case("insert-tenant-auto-fill-denied", Model::Relational, "insert", "events.tenant_id", Fixture::TenantEvents, "acme", r#"[{"effect":"allow","actions":["insert"],"resources":["table:tenant/acme/events"]},{"effect":"deny","actions":["insert"],"resources":["column:tenant/acme/events.tenant_id"]}]"#, "INSERT INTO events (id) VALUES (1)", Expected::Deny("column:events.tenant_id")),
    case("vector-search-content-allowed", Model::Vector, "select", "embeddings.content", Fixture::Embeddings, r#"[{"effect":"allow","actions":["select"],"resources":["table:embeddings"]}]"#, "VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] LIMIT 1", Expected::Allow),
    case("vector-search-content-denied", Model::Vector, "select", "embeddings.content", Fixture::Embeddings, r#"[{"effect":"allow","actions":["select"],"resources":["table:embeddings"]},{"effect":"deny","actions":["select"],"resources":["column:embeddings.content"]}]"#, "VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] LIMIT 1", Expected::Deny("column:embeddings.content")),
    case("graph-return-name-allowed", Model::Graph, "select", "graph.name", Fixture::SocialGraph, GRAPH_DENY_SECRET, "MATCH (n:User) RETURN n.name", Expected::Allow),
    case("graph-return-secret-denied", Model::Graph, "select", "graph.secret", Fixture::SocialGraph, GRAPH_DENY_SECRET, "MATCH (n:User) RETURN n.secret", Expected::Deny("column:graph.secret")),
    case("timeseries-select-value-allowed", Model::Timeseries, "select", "metrics.value", Fixture::Metrics, METRICS_DENY_TAGS, "SELECT value FROM metrics", Expected::Allow),
    case("timeseries-select-tags-denied", Model::Timeseries, "select", "metrics.tags", Fixture::Metrics, METRICS_DENY_TAGS, "SELECT tags FROM metrics", Expected::Deny("column:metrics.tags")),
];

#[test]
fn column_policy_conformance_corpus_covers_required_surface() {
    assert!(
        CORPUS.len() >= 30,
        "issue #271 requires at least 30 path x model x action cases"
    );
    let models: BTreeSet<_> = CORPUS.iter().map(|c| c.model).collect();
    assert_eq!(
        models,
        BTreeSet::from([
            Model::Relational,
            Model::Document,
            Model::Vector,
            Model::Graph,
            Model::Timeseries
        ])
    );
    for action in ["select", "update", "insert"] {
        assert!(
            CORPUS.iter().any(|c| c.action == action),
            "missing action {action}"
        );
    }
    for (idx, case) in CORPUS.iter().enumerate() {
        assert_case(idx, case);
    }
}
