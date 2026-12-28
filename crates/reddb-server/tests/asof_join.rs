use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn setup(statements: &[&str]) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    for sql in statements {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    rt
}

#[test]
fn asof_checks_only_referenced_lookup_columns() {
    let rt = setup(&[
        "CREATE TABLE requests (timestamp INT, symbol TEXT, item INT)",
        "CREATE TABLE prices (timestamp INT, symbol TEXT, price INT, hidden TEXT, quote_rank INT)",
        "INSERT INTO requests (timestamp,symbol,item) VALUES (10,'aa',1),(11,'bb',2)",
        "INSERT INTO prices (timestamp,symbol,price,hidden,quote_rank) VALUES (8,'aa',80,'aa',2),(9,'bb',90,'bb',1)",
    ]);
    let store = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
    store.create_user("reader", "p", Role::Read).unwrap();
    store
        .put_policy(
            Policy::from_json_str(
                r#"{"id":"quotes","version":1,"statements":[
        {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]},
        {"effect":"deny","actions":["select"],"resources":["column:prices.hidden"]}
    ]}"#,
            )
            .unwrap(),
        )
        .unwrap();
    store
        .attach_policy(PrincipalRef::User(UserId::platform("reader")), "quotes")
        .unwrap();
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    rt.set_auth_store(store);
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity("reader".into(), Role::Read);
    let join = "FROM requests r ASOF JOIN prices p ON r.timestamp >= p.timestamp";
    let keyed = format!("{join} AND r.symbol = p.symbol");
    assert_eq!(
        pairs(
            &rt,
            &format!(
                "SELECT r.item AS trade, p.price AS quote {keyed}
        WHERE p.price > 50 ORDER BY p.quote_rank"
            )
        ),
        vec![
            ("2".to_string(), "90".to_string()),
            ("1".to_string(), "80".to_string())
        ]
    );
    for sql in [
        format!("SELECT p.hidden {keyed}"),
        format!("SELECT r.item {keyed} WHERE p.hidden = 'aa'"),
        format!("SELECT r.item {keyed} ORDER BY p.hidden"),
        format!("SELECT r.item {join} AND r.symbol = p.hidden"),
        format!("SELECT * {keyed}"),
    ] {
        let error = rt.execute_query(&sql).map(|_| ()).expect_err(&sql);
        assert!(
            error.to_string().contains("permission denied"),
            "{sql}: {error}"
        );
    }
}

fn pairs(rt: &RedDBRuntime, sql: &str) -> Vec<(String, String)> {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .map(|row| {
            let get = |key| row.get(key).unwrap_or(&Value::Null).to_string();
            (get("trade"), get("quote"))
        })
        .collect()
}

#[test]
fn asof_uses_the_latest_eligible_point_and_breaks_ties_by_rid() {
    let rt = setup(&[
        "CREATE TIMESERIES ticks",
        "CREATE TIMESERIES quotes",
        "INSERT INTO ticks (metric,value,tags,timestamp) VALUES
         ('cpu',10.25,{},1796601600000000010),('mem',12.25,{},1796601600000000012),
         ('cpu',20.25,{},1796601600000000020),('cpu',40.25,{},1796601600000000040)",
        "INSERT INTO quotes (metric,value,tags,timestamp) VALUES
         ('cpu',30.25,{},1796601600000000030),('cpu',21.25,{},1796601600000000020),
         ('cpu',22.25,{},1796601600000000020),('cpu',42.25,{},1796601600000000041),
         ('gpu',400.25,{},1796601600000000040)",
    ]);
    let select = "SELECT t.value AS trade, q.value AS quote FROM ticks t";
    let join = "JOIN quotes q ON t.timestamp >= q.timestamp AND t.metric = q.metric";
    let expected = vec![
        ("10.25".to_string(), "NULL".to_string()),
        ("12.25".to_string(), "NULL".to_string()),
        ("20.25".to_string(), "22.25".to_string()),
        ("40.25".to_string(), "30.25".to_string()),
    ];
    assert_eq!(
        pairs(
            &rt,
            &format!("{select} ASOF LEFT {join} ORDER BY t.timestamp")
        ),
        expected
    );
    assert_eq!(
        pairs(&rt, &format!("{select} ASOF {join} ORDER BY t.timestamp")),
        expected[2..]
    );
    assert_eq!(
        pairs(
            &rt,
            &format!(
                "{select} ASOF LEFT JOIN quotes q
        ON q.metric = t.metric AND q.timestamp <= t.timestamp
        WHERE q.value > 22 ORDER BY t.timestamp LIMIT 1 OFFSET 1"
            )
        ),
        expected[3..]
    );
    assert_eq!(pairs(&rt, "SELECT ticks.value AS trade, quotes.value AS quote FROM ticks
        ASOF JOIN quotes ON ticks.timestamp >= quotes.timestamp ORDER BY ticks.timestamp DESC LIMIT 1"),
        vec![("40.25".to_string(), "400.25".to_string())]);
}

#[test]
fn asof_matches_only_visible_rows_and_never_pairs_null_keys() {
    let rt = setup(&[
        "SET CONFIG runtime.result_cache.enabled = false",
        "CREATE TABLE requests (timestamp INT, symbol TEXT, item INT, owner TEXT)",
        "CREATE TABLE prices (timestamp INT, symbol TEXT, price INT, owner TEXT)",
        "INSERT INTO requests (timestamp,symbol,item,owner) VALUES
         (NULL,'aa',1,'alice'), (8,NULL,2,'alice'), (9,'aa',3,'bob'), (15,'aa',4,'alice')",
        "INSERT INTO prices (timestamp,symbol,price,owner) VALUES
         (NULL,'aa',60,'alice'), (7,NULL,70,'alice'), (8,'aa',80,'alice'), (10,'aa',100,'bob')",
        "CREATE POLICY own ON requests FOR SELECT TO read USING (owner = 'alice')",
        "CREATE POLICY own ON prices FOR SELECT TO read USING (owner = 'alice')",
        "ALTER TABLE requests ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE prices ENABLE ROW LEVEL SECURITY",
    ]);
    set_current_auth_identity("alice".to_string(), Role::Read);
    let rows = pairs(
        &rt,
        "SELECT r.item AS trade, p.price AS quote
        FROM requests r ASOF LEFT JOIN prices p
        ON r.timestamp >= p.timestamp AND r.symbol = p.symbol ORDER BY r.item",
    );
    clear_current_auth_identity();
    assert_eq!(
        rows,
        vec![
            ("1".to_string(), "NULL".to_string()),
            ("2".to_string(), "NULL".to_string()),
            ("4".to_string(), "80".to_string()),
        ]
    );
}
