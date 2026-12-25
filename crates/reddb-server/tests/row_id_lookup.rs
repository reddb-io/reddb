//! Reading a row by its ID passes the same checks as any other read, however
//! the statement is written.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::Arc;

const SECRETS: [&str; 6] = ["s3cret", "9000", "theirs", "globex", "bob@", "cfg-value"];

/// `clerk` may read `pay`, `docs`, `net`, `vecs` and `series` without `salary`,
/// and `notes`, `orders` and `people`.
/// `stranger` may read nothing but `open`.
fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE open (id INT, txt TEXT)",
        "INSERT INTO open (id, txt) VALUES (1, 'free')",
        "CREATE TABLE hidden (id INT, txt TEXT)",
        "INSERT INTO hidden (id, txt) VALUES (1, 's3cret')",
        "CREATE VIEW hidden_view AS SELECT id, txt FROM hidden",
        "CREATE TABLE pay (id INT, note TEXT, salary TEXT, tenant_id TEXT)",
        "INSERT INTO pay (id, note, salary, tenant_id) VALUES (1, 'a', '9000', '9000')",
        "CREATE TABLE notes (id INT, txt TEXT)",
        "INSERT INTO notes (id, txt) VALUES (1, 'mine'), (2, 'theirs')",
        "CREATE POLICY own ON notes FOR SELECT USING (id = 1)",
        "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
        "CREATE TABLE orders (id INT, org TEXT) TENANT BY (org)",
        "INSERT INTO orders (id, org) VALUES (1, 'acme'), (2, 'globex')",
        "SET CONFIG demo.key = 'cfg-value'",
        "CREATE DOCUMENT docs",
        "INSERT INTO docs DOCUMENT VALUES ({id: 1, note: 'a', salary: '9000', tenant: '9000'})",
        "CREATE VIEW docs_view AS SELECT id, note FROM docs",
        "CREATE GRAPH net",
        "INSERT INTO net NODE (label, id, note, salary, tenant) VALUES ('Ana', 1, 'a', '9000', '9000')",
        "CREATE VIEW net_view AS SELECT id, note FROM net",
        "CREATE TIMESERIES series RETENTION 700 d",
        "ALTER TABLE series ADD COLUMN id INT",
        "ALTER TABLE series ADD COLUMN note TEXT",
        "ALTER TABLE series ADD COLUMN salary TEXT",
        "INSERT INTO series (metric, value, id, note, salary) VALUES ('m', 1.0, 1, 'a', '9000')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, tables, denied) in [
        (
            "clerk",
            r#""table:open","table:pay","table:notes","table:orders","table:people","table:docs","table:net","table:series","table:docs_view","table:net_view","table:__cte_c""#,
            r#""column:pay.salary","column:pay.tenant_id","column:docs.salary","column:docs.tenant","column:net.salary","column:net.tenant","column:series.salary""#,
        ),
        ("stranger", r#""table:open""#, r#""table:nothing""#),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["select"],"resources":["database:*",{tables}]}},
                {{"effect":"deny","actions":["select"],"resources":[{denied}]}}]}}"#
        );
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        // With a tenant, the user is the one of that name in the tenant.
        store
            .create_user_in_tenant(Some("acme"), user, "p", Role::Write)
            .expect("user of acme");
        for id in [UserId::platform(user), UserId::scoped("acme", user)] {
            store
                .attach_policy(PrincipalRef::User(id), user)
                .expect("attach policy");
        }
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
    runtime
}

/// The row ID of the row that was inserted as number `id`. A scan by the
/// embedder shows every row, also one that a row policy hides from `SELECT`.
fn row_id(runtime: &RedDBRuntime, table: &str, id: usize) -> u64 {
    let rows = runtime.scan_collection(table, None, 100).expect(table);
    let mut ids: Vec<u64> = rows.items.iter().map(|row| row.id.raw()).collect();
    ids.sort_unstable();
    ids[id - 1]
}

/// Everything that `user` gets back: the number of rows, and their content in
/// both forms in which a result leaves the server.
fn read(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<(usize, String), String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity(user.to_string(), Role::Write);
    runtime
        .execute_query_with_params(sql, &[])
        .map_err(|error| error.to_string())?;
    let result = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?
        .result;
    let content = format!("{:?} {:?}", result.records, result.pre_serialized_json);
    Ok((result.records.len(), content))
}

/// Every way to write the lookup.
fn forms(table: &str, rid: u64) -> Vec<String> {
    vec![
        format!("SELECT * FROM {table} WHERE _entity_id = {rid}"),
        format!("select * from {table} where _entity_id={rid}"),
        format!("  SELECT * FROM {table}  WHERE _entity_id  =  {rid}  "),
        format!("SELECT * FROM {table} AS t WHERE _entity_id = {rid}"),
        format!("SELECT * FROM {table} t WHERE _entity_id = {rid}"),
        format!("SELECT * FROM \"{table}\" WHERE _entity_id = {rid}"),
        format!("SELECT id FROM {table} WHERE _entity_id = {rid}"),
        format!("SELECT id FROM {table} WHERE rid = {rid}"),
        format!("SELECT id FROM {table} WHERE rid = {rid} LIMIT 1"),
        format!("SELECT * FROM {table} WHERE _entity_id = {rid} LIMIT 1"),
        format!("SELECT * FROM {table} WHERE _entity_id = {rid} AND id > 0"),
        format!("SELECT * FROM {table} WHERE rid = {rid}"),
    ]
}

fn assert_no_secret(runtime: &RedDBRuntime, user: &str, statements: &[String]) {
    let shown: Vec<_> = statements
        .iter()
        .filter_map(|sql| match read(runtime, user, sql) {
            Ok((_, content)) if SECRETS.iter().any(|secret| content.contains(secret)) => {
                Some(format!("{user}: {sql}\n    {content}"))
            }
            _ => None,
        })
        .collect();
    assert!(shown.is_empty(), "exposed:\n{}", shown.join("\n"));
}

#[test]
fn a_user_without_the_right_to_the_table_is_refused() {
    let runtime = runtime();
    for table in ["hidden", "pay", "notes", "orders"] {
        for sql in forms(table, row_id(&runtime, table, 1)) {
            let error = read(&runtime, "stranger", &sql).expect_err(&sql);
            assert!(error.contains("denied"), "{sql}: {error}");
        }
    }
    let hidden = row_id(&runtime, "hidden", 1);
    for user in ["clerk", "stranger"] {
        assert_no_secret(&runtime, user, &forms("hidden", hidden));
        assert_no_secret(&runtime, user, &forms("hidden_view", hidden));
    }
}

#[test]
fn an_allowed_user_gets_the_row() {
    let runtime = runtime();
    let open = row_id(&runtime, "open", 1);
    for user in ["clerk", "stranger"] {
        for sql in [
            format!("SELECT * FROM open WHERE _entity_id = {open}"),
            format!("select * from open where _entity_id={open}"),
            format!("SELECT * FROM open AS t WHERE _entity_id = {open}"),
            format!("SELECT txt FROM open WHERE _entity_id = {open}"),
        ] {
            let (rows, content) = read(&runtime, user, &sql).expect(&sql);
            assert_eq!(rows, 1, "{user}: {sql}");
            assert!(content.contains("free"), "{user}: {sql}: {content}");
        }
        let missing = format!("SELECT * FROM open WHERE _entity_id = {}", open + 100_000);
        assert_eq!(read(&runtime, user, &missing).expect(&missing).0, 0);
    }
}

/// The shortcut gave every column under its own name (B-389).
#[test]
fn the_lookup_returns_the_selected_columns() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result
    };
    run("CREATE TABLE plain (id INT, note TEXT)");
    run("INSERT INTO plain (id, note) VALUES (1, 'a'), (2, 'b')");
    let rid = row_id(&runtime, "plain", 2);
    for condition in ["_entity_id", "rid"] {
        let record = |select: &str| {
            let sql = format!("SELECT {select} FROM plain WHERE {condition} = {rid}");
            let mut records = run(&sql).records;
            assert_eq!(records.len(), 1, "{sql}");
            records.remove(0)
        };
        let named = record("note AS x");
        assert_eq!(named.get("x"), Some(&Value::text("b")), "{condition}");
        assert_eq!(named.get("id"), None, "{condition}");
        assert_eq!(record("id + 1 AS x").get("x"), Some(&Value::Integer(3)));
        assert_eq!(record("*").get("note"), Some(&Value::text("b")));
        assert_eq!(record("COUNT(*) AS c").get("note"), None);
    }
}

#[test]
fn a_denied_column_is_not_shown() {
    let runtime = runtime();
    let pay = row_id(&runtime, "pay", 1);
    assert_no_secret(&runtime, "clerk", &forms("pay", pay));
    let sql = format!("SELECT * FROM pay WHERE _entity_id = {pay}");
    let error = read(&runtime, "clerk", &sql).expect_err(&sql);
    assert!(
        error.contains("a column of `pay`") && !error.contains("salary"),
        "{error}"
    );
    let sql = format!("SELECT note FROM pay WHERE _entity_id = {pay}");
    assert_eq!(read(&runtime, "clerk", &sql).expect(&sql).0, 1);
}

/// The rights are checked for the named columns alone, so nothing else of the
/// row may leave the server, whatever kind of row it is.
#[test]
fn only_the_named_columns_leave_the_server() {
    let runtime = runtime();
    let mut wrong = Vec::new();
    for (source, table) in [
        ("pay", "pay"),
        ("docs", "docs"),
        ("docs_view", "docs"),
        ("net", "net"),
        ("net_view", "net"),
        ("series", "series"),
    ] {
        let rid = row_id(&runtime, table, 1);
        // `SELECT *` makes a column of everything that the CTE hands over.
        let cte = format!("WITH c AS (SELECT note FROM {source} WHERE id > 0) SELECT * FROM c");
        let shown = read(&runtime, "clerk", &cte);
        if !matches!(&shown, Ok((1, content)) if !content.contains("9000")) {
            wrong.push(format!("{cte}: {shown:?}"));
        }
        for select in ["note", "note AS x", "t.note", "DISTINCT note", "note, rid"] {
            for rest in [
                format!("WHERE rid = {rid}"),
                format!("WHERE rid = {rid} LIMIT 1"),
                format!("WHERE rid = {rid} AND rid > 0"),
                "WHERE id = 1".to_string(),
                "WHERE id > 0 ORDER BY id LIMIT 1".to_string(),
                "WHERE id IN (1, 2)".to_string(),
                "LIMIT 1".to_string(),
            ] {
                let sql = format!("SELECT {select} FROM {source} t {rest}");
                match read(&runtime, "clerk", &sql) {
                    Ok((1, content))
                        if !content.contains("9000")
                            && !content.contains("body")
                            && content.contains("note") | content.contains("\"x\"") => {}
                    other => wrong.push(format!("{sql}\n    {other:?}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "wrong:\n{}", wrong.join("\n"));
}

/// The names of a row can come in any order. That must not decide what the
/// server says about it.
#[test]
fn every_row_has_the_same_fields() {
    let runtime = runtime();
    for id in 2..=20 {
        for sql in [
            format!("INSERT INTO pay (id, note, salary, tenant_id) VALUES ({id}, 'a', '9000', '9000')"),
            format!("INSERT INTO docs DOCUMENT VALUES ({{id: {id}, note: 'a', salary: '9000', tenant: '9000'}})"),
            format!("INSERT INTO net NODE (label, id, note, salary, tenant) VALUES ('Ana', {id}, 'a', '9000', '9000')"),
            format!("INSERT INTO series (metric, value, id, note, salary) VALUES ('m', {id}.0, {id}, 'a', '9000')"),
        ] {
            runtime.execute_query(&sql).expect(&sql);
        }
    }
    for table in ["pay", "docs", "net", "series"] {
        for rest in [
            "ORDER BY CASE WHEN note = 'b' THEN 0 ELSE 1 END, id DESC",
            "WHERE id > 0 ORDER BY id",
            "",
        ] {
            let sql = format!("SELECT note FROM {table} {rest}");
            let (count, content) = read(&runtime, "clerk", &sql).expect(&sql);
            assert_eq!(count, 20, "{sql}");
            assert!(!content.contains("9000"), "{sql}: {content}");
            set_current_auth_identity("clerk".to_string(), Role::Write);
            let result = runtime.execute_query(&sql);
            clear_current_auth_identity();
            let rows = result.expect(&sql).result.records;
            let fields = |row: usize| {
                let mut names = rows[row].column_names();
                names.sort();
                names
            };
            for row in 1..rows.len() {
                assert_eq!(fields(row), fields(0), "{sql}, row {row}");
            }
            if table == "series" && rest.contains("CASE") {
                let collection = rows[0].get("collection");
                assert_eq!(collection, Some(&Value::text("series")), "{sql}");
            }
        }
    }
}

/// The server reads a row's `rtenant` from its field `tenant_id` or `tenant`.
#[test]
fn the_tenant_of_a_row_needs_the_right_to_its_field() {
    let runtime = runtime();
    for (table, name) in [("pay", "rtenant"), ("pay", "tenant"), ("docs", "rtenant")] {
        for sql in [
            format!("SELECT {name} FROM {table}"),
            format!("SELECT id FROM {table} WHERE {name} = '9000'"),
            format!("SELECT id FROM {table} ORDER BY {name}"),
        ] {
            let error = read(&runtime, "clerk", &sql).expect_err(&sql);
            assert!(error.contains("denied"), "{sql}: {error}");
        }
    }
    let sql = "SELECT id, rtenant FROM pay";
    let own = runtime.execute_query(sql).expect(sql).result;
    let tenant = own.records[0].get("rtenant");
    assert_eq!(tenant, Some(&Value::text("9000")), "without a login");
}

#[test]
fn a_renamed_column_has_its_value() {
    let runtime = runtime();
    for table in ["pay", "docs", "net"] {
        let rid = row_id(&runtime, table, 1);
        let sql = format!("SELECT note AS x FROM {table} WHERE rid = {rid}");
        let result = runtime.execute_query(&sql).expect(&sql).result;
        assert_eq!(result.columns, ["x"], "{sql}");
        let value = result.records[0].get("x");
        assert_eq!(value, Some(&Value::text("a")), "{sql}");
    }
}

#[test]
fn row_policies_and_tenants_hide_the_row() {
    let runtime = runtime();
    let (mine, theirs) = (row_id(&runtime, "notes", 1), row_id(&runtime, "notes", 2));
    assert_no_secret(&runtime, "clerk", &forms("notes", theirs));
    let sql = format!("SELECT * FROM notes WHERE _entity_id = {mine}");
    assert_eq!(read(&runtime, "clerk", &sql).expect(&sql).0, 1);

    set_current_tenant("globex".into());
    let (acme, globex) = (row_id(&runtime, "orders", 1), row_id(&runtime, "orders", 2));
    clear_current_tenant();
    assert_no_secret(&runtime, "clerk", &forms("orders", globex));
    set_current_tenant("acme".into());
    assert_no_secret(&runtime, "clerk", &forms("orders", globex));
    let sql = format!("SELECT * FROM orders WHERE _entity_id = {acme}");
    let own = read(&runtime, "clerk", &sql);
    clear_current_tenant();
    assert_eq!(own.expect(&sql).0, 1);
}

#[test]
fn a_mask_stays_on() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE people (id INT, email TEXT MASKED WITH (FUNCTION = 'email()'))",
        "INSERT INTO people (id, email) VALUES (1, 'bob@example.com')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let bob = row_id(&runtime, "people", 1);
    assert_no_secret(&runtime, "clerk", &forms("people", bob));
    let sql = format!("SELECT * FROM people WHERE _entity_id = {bob}");
    assert_eq!(read(&runtime, "clerk", &sql).expect(&sql).0, 1);
}

#[test]
fn system_collections_stay_closed() {
    let runtime = runtime();
    let last = row_id(&runtime, "pay", 1) + 50;
    for table in ["red.config", "red_config", "red.vault", "red_vault"] {
        for rid in 1..last {
            let sql = format!("SELECT * FROM {table} WHERE _entity_id = {rid}");
            assert_no_secret(&runtime, "clerk", &[sql]);
        }
    }
}

#[test]
fn the_shortcut_serves_only_a_server_without_login_and_policies() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE plain (id INT)",
        "INSERT INTO plain (id) VALUES (1)",
        "CREATE TABLE guarded (id INT)",
        "INSERT INTO guarded (id) VALUES (1), (2)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let plain = row_id(&runtime, "plain", 1);
    let hidden = row_id(&runtime, "guarded", 2);
    for sql in [
        "CREATE POLICY own ON guarded FOR SELECT USING (id = 1)",
        "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let sql = format!("SELECT * FROM plain WHERE _entity_id = {plain}");
    let result = runtime.execute_query(&sql).expect(&sql);
    assert_eq!(result.engine, "fast-entity-lookup");
    assert_eq!(result.result.records.len(), 1);

    let sql = format!("SELECT * FROM guarded WHERE _entity_id = {hidden}");
    let result = runtime.execute_query(&sql).expect(&sql);
    assert_ne!(result.engine, "fast-entity-lookup");
    assert!(result.result.records.is_empty());
}
