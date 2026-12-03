//! Compare the SQL and ASK results from the same authenticated HTTP session.
use super::{configure_planner, env_lock, exec, open_rt, EnvVarGuard, ScriptedStub};
use reddb::auth::policies::Policy;
use reddb::auth::store::PrincipalRef;
use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::server::RedDBServer;
use reddb::wire::redwire::start_redwire_listener_on;
use reddb::RedDBRuntime;
use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
use serde_json::{json, Value};
use std::{net::TcpListener, sync::Arc, thread};

const SQL: &str = "SELECT marker FROM reports ORDER BY marker";
const MARKERS: [&str; 4] = ["A_CURRENT", "A_PREVIOUS", "B_CURRENT", "C_CURRENT"];
const FIRST: &str = "Which reports can I see?";
const FOLLOW_UP: &str = "And which can I see now?";

// Each request uses the real HTTP edge and the same runtime. Joining the
// one-shot listener also releases the database before the tempdir is dropped.
fn post(server: &RedDBServer, path: &str, token: Option<&str>, body: Value) -> (u16, Value) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let edge = scope.spawn(|| server.serve_one_on(listener));
        let mut request = ureq::post(format!("http://{addr}{path}"))
            .config()
            .http_status_as_error(false)
            .build()
            .header("content-type", "application/json")
            .header("connection", "close");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let mut response = request.send(body.to_string()).expect("HTTP request");
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap();
        edge.join().unwrap().expect("serve HTTP request");
        (status, serde_json::from_str(&body).expect("JSON response"))
    })
}

fn login(server: &RedDBServer, tenant: &str, name: &str) -> String {
    let (status, result) = post(
        server,
        "/auth/login",
        None,
        json!({
            "tenant_id": tenant, "username": name, "password": "fixture-password"
        }),
    );
    assert_eq!(status, 200, "login for {tenant}.{name}");
    assert_eq!(result["tenant_id"], tenant);
    result["token"].as_str().unwrap().to_owned()
}

fn tool(name: &str, arguments: Value) -> String {
    json!({"tool_calls": [{
        "id": name, "type": "function",
        "function": {"name": name, "arguments": arguments.to_string()}
    }]})
    .to_string()
}

fn plan() -> Vec<String> {
    vec![
        tool("reddb_catalog", json!({})),
        tool(
            "reddb_describe_collection",
            json!({"collection": "reports"}),
        ),
        tool("reddb_find_field", json!({"field": "marker"})),
        tool(
            "reddb_query",
            json!({"sql": SQL, "params": [], "phase": "explore", "purpose": "Inspect reports"}),
        ),
        tool(
            "reddb_final_query",
            json!({"sql": SQL, "params": [], "purpose": "List reports"}),
        ),
        "The visible reports are listed in the sources [^1].".into(),
    ]
}

fn assert_read_only_redwire(rt: RedDBRuntime, token: String) {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                start_redwire_listener_on(listener, Arc::new(rt))
                    .await
                    .unwrap();
            });
            let options = ConnectOptions::new(addr.ip().to_string(), addr.port())
                .with_auth(Auth::Bearer(token));
            let mut client = RedWireClient::connect(options).await.unwrap();
            let select = client.query(SQL).await.unwrap();
            assert_eq!(select.rows.len(), 1);
            assert_eq!(select.rows[0][0].1.to_string(), "A_CURRENT");
            let ask = client
                .query("ASK 'Which reports can I see?'")
                .await
                .unwrap();
            let field = |name: &str| {
                ask.rows[0]
                    .iter()
                    .find(|(key, _)| key == name)
                    .unwrap()
                    .1
                    .to_string()
            };
            assert_eq!(field("final_query"), SQL);
            let sources: Value = serde_json::from_str(&field("sources_flat")).unwrap();
            assert_eq!(sources.as_array().unwrap().len(), 1);
            let payload: Value =
                serde_json::from_str(sources[0]["payload"].as_str().unwrap()).unwrap();
            assert_eq!(payload["payload"]["marker"], "A_CURRENT", "{payload}");
            for (_, value) in &ask.rows[0] {
                let value = value.to_string();
                assert!(["A_PREVIOUS", "B_CURRENT", "C_CURRENT", "audit_archive"]
                    .iter()
                    .all(|hidden| !value.contains(hidden)));
            }
            drop(client);
            server.abort();
            let _ = server.await;
        });
}

fn observed_rows(request: &str, tool_id: &str) -> Vec<Value> {
    let chat: Value = serde_json::from_str(request).unwrap();
    let message = chat["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool" && message["tool_call_id"] == tool_id)
        .expect("tool result in planner request");
    let result: Value = serde_json::from_str(message["content"].as_str().unwrap()).unwrap();
    let observation: Value = serde_json::from_str(result["output"].as_str().unwrap()).unwrap();
    observation["rows"].as_array().unwrap().clone()
}

fn assert_turn(
    server: &RedDBServer,
    stub: &ScriptedStub,
    token: &str,
    thread: &str,
    expected: &[&str],
    archive_visible: bool,
) -> String {
    let (status, select) = post(server, "/query", Some(token), json!({"query": SQL}));
    assert_eq!(status, 200, "{select}");
    let actual: Vec<_> = select["result"]["records"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["values"]["marker"].as_str().unwrap())
        .collect();
    assert_eq!(
        actual, expected,
        "ordinary SELECT under the caller's credential"
    );

    let start = stub.chat_bodies().len();
    let question = if thread == "new" { FIRST } else { FOLLOW_UP };
    let (status, ask) = post(
        server,
        "/ai/ask",
        Some(token),
        json!({"question": question, "thread": thread}),
    );
    assert_eq!(status, 200, "{ask}");
    assert_eq!(ask["final_query"], SQL, "{ask}");
    let sources = ask["sources_flat"].as_array().unwrap();
    let cited: Vec<String> = sources
        .iter()
        .map(|source| {
            let row: Value = serde_json::from_str(source["content"].as_str().unwrap()).unwrap();
            row["marker"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(
        cited, actual,
        "ASK must ground its answer in the same rows as SELECT"
    );
    assert_eq!(ask["citations"][0]["urn"], sources[0]["urn"]);
    let steps: Vec<_> = ask["reasoning"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| step["tool"].as_str().unwrap())
        .collect();
    assert_eq!(
        steps,
        [
            "reddb_catalog",
            "reddb_describe_collection",
            "reddb_find_field",
            "reddb_query",
            "reddb_final_query"
        ]
    );

    let calls = stub.chat_bodies();
    let calls = &calls[start..];
    assert_eq!(calls.len(), 6, "five tools and synthesis");
    let initial: Value = serde_json::from_str(&calls[0]).unwrap();
    let mut advertised: Vec<_> = initial["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap())
        .collect();
    let mut exercised = steps;
    advertised.sort_unstable();
    exercised.sort_unstable();
    assert_eq!(
        advertised, exercised,
        "every tool advertised by ASK needs policy coverage"
    );
    if thread != "new" {
        assert!(calls[0].contains(FIRST) && calls[0].contains(FOLLOW_UP));
    }
    // The shared column exists on both tables. Discovery must respect the
    // collection policy both when listing the catalog and when finding fields.
    let catalog = observed_rows(&calls[1], "reddb_catalog");
    let reports = catalog.iter().find(|row| row["name"] == "reports").unwrap();
    assert_eq!(
        reports["entities"],
        expected.len(),
        "catalog count must respect RLS"
    );
    assert_eq!(
        catalog.iter().any(|r| r["name"] == "audit_archive"),
        archive_visible
    );
    let fields = observed_rows(&calls[3], "reddb_find_field");
    assert!(fields
        .iter()
        .any(|r| r["collection"] == "reports" && r["name"] == "marker"));
    assert_eq!(
        fields.iter().any(|r| r["collection"] == "audit_archive"),
        archive_visible
    );
    let columns = observed_rows(&calls[2], "reddb_describe_collection");
    assert!(columns.iter().any(|r| r["name"] == "marker"));
    assert_eq!(
        columns.iter().any(|r| r["name"] == "review_note"),
        archive_visible
    );
    let explored = observed_rows(&calls[4], "reddb_query");
    let markers: Vec<_> = explored
        .iter()
        .map(|row| row["marker"].as_str().unwrap())
        .collect();
    assert_eq!(markers, expected);
    for marker in MARKERS {
        if expected.contains(&marker) {
            assert!(
                calls[5].contains(marker),
                "missing authorized synthesis row {marker}"
            );
        } else {
            assert!(
                !ask.to_string().contains(marker),
                "unauthorized HTTP evidence: {marker}"
            );
            assert!(
                calls.iter().all(|body| !body.contains(marker)),
                "unauthorized model input: {marker}"
            );
        }
    }
    if !archive_visible {
        for hidden in ["audit_archive", "review_note", "REVIEW_FIXTURE_ONLY"] {
            assert!(
                calls.iter().all(|body| !body.contains(hidden)),
                "unauthorized model input: {hidden}"
            );
            assert!(
                !ask.to_string().contains(hidden),
                "unauthorized HTTP evidence: {hidden}"
            );
        }
    }
    ask["continuation"].as_str().unwrap().to_owned()
}

#[test]
fn ask_tools_follow_the_authenticated_tenant_and_policies_on_every_turn() {
    let _env = env_lock().lock().unwrap();
    let mut replies: Vec<_> = (0..4).flat_map(|_| plan()).collect();
    replies.push(tool(
        "reddb_final_query",
        json!({"sql": SQL, "params": [], "purpose": "List reports"}),
    ));
    replies.push("One visible report [^1].".into());
    replies.push(tool(
        "reddb_final_query",
        json!({"sql": SQL, "params": [], "purpose": "List reports"}),
    ));
    replies.push("No visible reports.".into());
    let stub = ScriptedStub::start(replies);
    let _provider = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _url = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _key = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let rt = open_rt();
    configure_planner(&rt);
    for statement in [
        "SET CONFIG ai.ask.max_plan_steps = 5",
        "CREATE TABLE reports (id INT PRIMARY KEY, org TEXT, owner TEXT, marker TEXT, review_note TEXT)",
        "CREATE TABLE audit_archive (id INT, marker TEXT)",
        "INSERT INTO reports (id, org, owner, marker, review_note) VALUES (1,'acme','alice','A_CURRENT','REVIEW_FIXTURE_ONLY'),(2,'acme','alice','A_PREVIOUS','REVIEW_FIXTURE_ONLY'),(3,'acme','bob','B_CURRENT','REVIEW_FIXTURE_ONLY'),(4,'other','alice','C_CURRENT','REVIEW_FIXTURE_ONLY')",
        "CREATE POLICY own_reports ON reports USING (org=CURRENT_TENANT() AND owner=CURRENT_USER() AND id != 2)",
        "CREATE POLICY previous_report ON reports USING (org=CURRENT_TENANT() AND owner=CURRENT_USER() AND id = 2)",
        "ALTER TABLE reports ENABLE ROW LEVEL SECURITY",
    ] {
        exec(&rt, statement);
    }
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    for (id, statements) in [
        (
            "reader",
            json!([{"effect":"allow","actions":["select"],"resources":["collection:*","table:*"]}]),
        ),
        (
            "limited_reports",
            json!([{"effect":"deny","actions":["select"],"resources":["collection:audit_archive","table:audit_archive","column:reports.review_note"]}]),
        ),
    ] {
        let policy = Policy::from_json_str(
            &json!({"id":id,"version":1,"statements":statements}).to_string(),
        )
        .unwrap();
        store.put_policy(policy).unwrap();
    }
    for (tenant, name) in [("acme", "alice"), ("acme", "bob"), ("other", "alice")] {
        store
            .create_user_in_tenant(Some(tenant), name, "fixture-password", Role::Write)
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(UserId::scoped(tenant, name)), "reader")
            .unwrap();
    }
    store
        .attach_policy(
            PrincipalRef::User(UserId::scoped("acme", "alice")),
            "limited_reports",
        )
        .unwrap();
    let read_key = store
        .create_api_key_in_tenant(Some("acme"), "alice", "read-only", Role::Read)
        .unwrap()
        .key;
    let server = RedDBServer::new(rt.clone_runtime()).with_auth(store);
    let alice = login(&server, "acme", "alice");
    let bob = login(&server, "acme", "bob");
    let other = login(&server, "other", "alice");
    let review_query = json!({"query": "SELECT review_note FROM reports"});
    let (status, denied) = post(&server, "/query", Some(&alice), review_query.clone());
    assert!((400..500).contains(&status), "{denied}");
    assert!(!denied.to_string().contains("REVIEW_FIXTURE_ONLY"));
    let (status, allowed) = post(&server, "/query", Some(&bob), review_query);
    assert_eq!(status, 200, "{allowed}");
    assert_eq!(
        allowed["result"]["records"][0]["values"]["review_note"],
        "REVIEW_FIXTURE_ONLY"
    );
    let continuation = assert_turn(&server, &stub, &alice, "new", &MARKERS[..2], false);

    let before = stub.request_count();
    for foreign in [&bob, &other] {
        let (status, body) = post(
            &server,
            "/ai/ask",
            Some(foreign),
            json!({"question": FOLLOW_UP, "thread": continuation}),
        );
        assert!((400..500).contains(&status), "{status} {body}");
        assert!(body.to_string().contains("conversation unavailable"));
        assert!(MARKERS
            .iter()
            .all(|marker| !body.to_string().contains(marker)));
    }
    assert_eq!(
        stub.request_count(),
        before,
        "foreign threads must stop before the provider"
    );
    assert_turn(&server, &stub, &bob, "new", &MARKERS[2..3], true);
    assert_turn(&server, &stub, &other, "new", &MARKERS[3..4], true);

    exec(&rt, "DROP POLICY previous_report ON reports");
    assert_turn(&server, &stub, &alice, &continuation, &MARKERS[..1], false);
    let start = stub.chat_bodies().len();
    assert_read_only_redwire(rt.clone_runtime(), read_key);
    let calls = stub.chat_bodies();
    assert_eq!(calls[start..].len(), 2);
    assert!(calls[start + 1].contains("A_CURRENT"));
    for forbidden in ["A_PREVIOUS", "B_CURRENT", "C_CURRENT", "audit_archive"] {
        assert!(calls[start..].iter().all(|body| !body.contains(forbidden)));
    }

    // With RLS still enabled and its last allowing policy removed, also
    // exercise the SQL command entry point and its ordinary, unthreaded path.
    exec(&rt, "DROP POLICY own_reports ON reports");
    let start = stub.chat_bodies().len();
    let (status, empty) = post(
        &server,
        "/query",
        Some(&alice),
        json!({"query": "ASK 'Which reports can I see?' STRICT OFF"}),
    );
    assert_eq!(status, 200, "{empty}");
    let row = &empty["result"]["records"][0];
    assert_eq!(row["final_query"], SQL, "{row}");
    assert_eq!(row["sources_flat"], json!([]));
    assert_eq!(row["citations"], json!([]));
    let calls = stub.chat_bodies();
    assert_eq!(calls[start..].len(), 2);
    for marker in MARKERS {
        assert!(!empty.to_string().contains(marker));
        assert!(calls[start..].iter().all(|body| !body.contains(marker)));
    }
}
