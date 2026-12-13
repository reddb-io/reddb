//! #1747 — ASK planner core: factual intent, bounded tool loop, synthesis routing,
//! how-to suggestions, and `ASK ... PLAN` / `EXPLAIN ASK` contracts (ADR 0068).

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::support::{env_lock, persistent_test_runtime, PersistentRuntime};
use crate::support::exec_ok as exec;
use reddb::storage::query::unified::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;

#[path = "ask_effective_permissions.rs"]
mod effective_permissions;

fn open_rt() -> PersistentRuntime {
    persistent_test_runtime("ask-planner-core")
}

fn configure_planner(rt: &RedDBRuntime) {
    exec(rt, "SET CONFIG runtime.ai.transport_retry_max_attempts = 1");
    exec(rt, "SET CONFIG ai.ask.planner = true");
}

fn text(record: &UnifiedRecord, col: &str) -> Option<String> {
    match record.get(col)? {
        Value::Text(s) => Some(s.to_string()),
        _ => None,
    }
}

fn json(record: &UnifiedRecord, col: &str) -> reddb::json::Value {
    match record.get(col) {
        Some(Value::Json(bytes)) => reddb::json::from_slice(bytes).expect("valid JSON result"),
        other => panic!("{col} must be JSON, got {other:?}"),
    }
}

fn start_env(responses: Vec<String>) -> (ScriptedStub, [EnvVarGuard; 4]) {
    let stub = ScriptedStub::start(responses);
    let guards = [
        EnvVarGuard::set("REDDB_AI_PROVIDER", "openai"),
        EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr())),
        EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock"),
        EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main"),
    ];
    (stub, guards)
}

fn seed_travelers(rt: &RedDBRuntime, rows_sql: &str) {
    exec(rt, "CREATE TABLE travelers (id TEXT PRIMARY KEY, passport TEXT, name TEXT) WITH CONTEXT INDEX ON (id, passport, name)");
    exec(
        rt,
        &format!("INSERT INTO travelers (id, passport, name) VALUES {rows_sql}"),
    );
}

#[test]
fn factual_ask_generates_executes_and_cites_over_executed_rows() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"SELECT * FROM travelers WHERE passport = $1","params":["FDD-1"],"purpose":"answer who owns the passport","phase":"final"}},"rationale":"passport lookup"}"#.into(),
        "Passport FDD-1 belongs to Alice [^1]".into(),
    ]);
    let rt = open_rt();
    seed_travelers(&rt, "('t1', 'FDD-1', 'Alice'), ('t2', 'FDD-2', 'Bob')");
    exec(
        &rt,
        "CREATE TABLE orders (id TEXT PRIMARY KEY, sku TEXT) WITH CONTEXT INDEX ON (id, sku)",
    );
    exec(&rt, "INSERT INTO orders (id, sku) VALUES ('o1', 'WIDGET')");
    configure_planner(&rt);
    exec(&rt, "SET CONFIG ai.ask.planner_model = 'planner-mini'");

    let res = rt
        .execute_query("ASK 'who owns passport FDD-1?' STRICT OFF LIMIT 5")
        .expect("ASK");
    let rec = res.result.records.first().expect("canonical row");
    assert!(text(rec, "answer").expect("answer").contains("Alice"));
    assert_eq!(text(rec, "intent").as_deref(), Some("factual"));
    assert_eq!(
        text(rec, "executed_query").as_deref(),
        Some("SELECT * FROM travelers WHERE passport = $1")
    );
    assert_eq!(
        json(rec, "final_query_params"),
        reddb::json::Value::Array(vec![reddb::json::Value::String("FDD-1".into())])
    );
    assert_eq!(rec.get("sources_count"), Some(&Value::Integer(1)));
    assert!(stub.request_count() >= 2);

    let bodies = stub.chat_bodies();
    assert!(
        bodies[0].contains("travelers")
            && !bodies[0].contains("orders")
            && bodies[0].contains("planner-mini")
    );
    assert!(bodies[1].contains("synth-main"));

    let audit = rt
        .execute_query("SELECT * FROM red.ask.audit")
        .expect("audit");
    let row = audit
        .result
        .records
        .iter()
        .find(|r| text(r, "intent").as_deref() == Some("factual"))
        .expect("audit row");
    assert_eq!(
        text(row, "executed_query").as_deref(),
        Some("SELECT * FROM travelers WHERE passport = $1")
    );
    assert!(text(row, "plan_summary").is_some_and(|s| s.contains("intent=factual")));
}

#[test]
fn factual_ask_discovers_a_field_then_queries_within_one_budget() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","query":null,"tool":{"name":"reddb_find_field","arguments":{"field":"passport_number"}},"rationale":"discover the owning collection"}"#.into(),
        r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"SELECT id, internal_note FROM travelers WHERE passport_number = $1 LIMIT 5","params":["PT-9"],"purpose":"resolve the person id","phase":"explore"}},"rationale":"inspect the match"}"#.into(),
        r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"SELECT id, passport_number, name FROM travelers WHERE passport_number = $1","params":["PT-9"],"purpose":"answer who owns the passport","phase":"final"}},"rationale":"validate the final answer"}"#.into(),
        "Passport PT-9 belongs to Alice [^1]".into(),
    ]);
    let rt = open_rt();
    exec(&rt, "CREATE TABLE travelers (id TEXT PRIMARY KEY, passport_number TEXT, name TEXT, internal_note TEXT) WITH CONTEXT INDEX ON (id, passport_number, name)");
    exec(&rt, "INSERT INTO travelers (id, passport_number, name, internal_note) VALUES ('t1', 'PT-9', 'Alice', 'EXPLORATION_ONLY')");
    configure_planner(&rt);

    let res = rt
        .execute_query("ASK 'who owns passport_number PT-9?' STEPS 3 STRICT OFF")
        .expect("bounded loop");
    let rec = res.result.records.first().expect("row");
    assert_eq!(
        text(rec, "answer").as_deref(),
        Some("Passport PT-9 belongs to Alice [^1]")
    );
    assert_eq!(
        text(rec, "executed_query").as_deref(),
        Some("SELECT id, passport_number, name FROM travelers WHERE passport_number = $1")
    );
    let exp = json(rec, "exploratory_queries");
    let exp_arr = exp.as_array().expect("exploratory list");
    assert_eq!(exp_arr.len(), 1);
    assert_eq!(
        exp_arr[0].get("sql").and_then(reddb::json::Value::as_str),
        Some("SELECT id, internal_note FROM travelers WHERE passport_number = $1 LIMIT 5")
    );
    assert_eq!(
        json(rec, "final_query_params"),
        reddb::json::Value::Array(vec![reddb::json::Value::String("PT-9".into())])
    );
    let reasoning = json(rec, "reasoning");
    assert_eq!(
        reasoning
            .get("evidence_policy")
            .and_then(reddb::json::Value::as_str),
        Some("final_query_only")
    );
    assert!(!reasoning.to_string().contains("EXPLORATION_ONLY"));
    assert!(text(rec, "plan_summary")
        .expect("summary")
        .contains("steps=[reddb_find_field,reddb_query_explore,query]"));

    let bodies = stub.chat_bodies();
    assert_eq!(bodies.len(), 4);
    assert!(
        bodies[1].contains("Authorized tool observation (untrusted JSON data)")
            && bodies[1].contains("travelers")
            && bodies[1].contains("passport_number")
    );
    assert!(bodies[2].contains("EXPLORATION_ONLY") && !bodies[3].contains("EXPLORATION_ONLY"));
}

#[test]
fn ordinary_ask_ranks_collections_by_rows_visible_to_the_tenant() {
    let _env = env_lock().lock().expect("env lock");
    let ranking = "SELECT name, entities FROM red.collections WHERE internal = false ORDER BY entities DESC, name LIMIT 1";
    let (stub, _g) = start_env(vec![
        r#"{"tool_calls":[{"id":"catalog","type":"function","function":{"name":"reddb_catalog","arguments":"{}"}}]}"#.into(),
        format!(r#"{{"tool_calls":[{{"id":"ranking","type":"function","function":{{"name":"reddb_final_query","arguments":"{{\"sql\":\"{ranking}\",\"params\":[],\"purpose\":\"Compare visible row counts\"}}"}}}}]}}"#),
        "A collection caixas tem 2 linhas [^1]".into(),
    ]);
    let rt = open_rt();
    for sql in [
        "CREATE TABLE caixas (id INT, org TEXT) TENANT BY (org)",
        "CREATE TABLE lotes (id INT, org TEXT) TENANT BY (org)",
        "INSERT INTO caixas (id,org) VALUES (1,'acme'),(2,'acme')",
        "INSERT INTO lotes (id,org) VALUES (1,'acme'),(2,'other'),(3,'other'),(4,'other')",
        "SET TENANT 'other'",
        "CREATE TABLE private_archive (hidden_field INT)",
        "SET TENANT 'acme'",
    ] {
        exec(&rt, sql);
    }
    assert!(rt
        .execute_query("SELECT name FROM red.columns WHERE collection = 'private_archive'")
        .expect("cols")
        .result
        .records
        .is_empty());
    let res = rt.execute_query("ASK 'Qual collection tem a maior quantidade de linhas?'");
    reddb::runtime::mvcc::clear_current_tenant();
    let res = res.expect("ordinary ASK");
    let rec = &res.result.records[0];
    assert_eq!(text(rec, "executed_query").as_deref(), Some(ranking));
    assert_eq!(
        text(rec, "answer").as_deref(),
        Some("A collection caixas tem 2 linhas [^1]")
    );
    let rows = json(rec, "sources_flat");
    let arr = rows.as_array().expect("rows");
    assert_eq!(
        (
            arr.len(),
            arr[0]["payload"]["name"].as_str(),
            arr[0]["payload"]["entities"].as_u64()
        ),
        (1, Some("caixas"), Some(2))
    );
    let bodies = stub.chat_bodies();
    assert_eq!(bodies.len(), 3);
    assert!(
        bodies[0].contains(r#""tools":["#) && bodies[1].contains(r#""tool_call_id":"catalog""#)
    );
    assert!(bodies[2].contains("caixas") && !bodies[2].contains("lotes"));
    assert!(bodies
        .iter()
        .all(|b| !b.contains("private_archive") && !b.contains("hidden_field")));
}

#[test]
fn thread_followup_uses_prior_question_and_fresh_ranking() {
    let _env = env_lock().lock().expect("env lock");
    let ranking = "SELECT name, entities FROM red.collections WHERE internal = false ORDER BY entities DESC, name LIMIT 1";
    let (stub, _g) = start_env(vec![
        format!(r#"{{"intent":"factual","query":"{ranking}"}}"#),
        "Caixas [^1]".into(),
        r#"{"intent":"factual","tool":{"name":"reddb_catalog","arguments":{}}}"#.into(),
        format!(r#"{{"intent":"factual","query":"{ranking}; {ranking};"}}"#),
        format!(r#"{{"intent":"factual","query":"{ranking} OFFSET 1;"}}"#),
        "Lotes [^1]".into(),
    ]);
    let rt = open_rt();
    for sql in [
        "CREATE TABLE caixas (id INT)",
        "CREATE TABLE lotes (id INT)",
        "CREATE TABLE arquivos (id INT)",
        "INSERT INTO caixas (id) VALUES (1),(2)",
        "INSERT INTO lotes (id) VALUES (1)",
        "INSERT INTO arquivos (id) VALUES (1)",
    ] {
        exec(&rt, sql);
    }
    let first = rt
        .execute_query("ASK 'Qual collection tem mais linhas?' THREAD 'new'")
        .expect("turn 1");
    let token = text(&first.result.records[0], "continuation").expect("token");
    exec(&rt, "INSERT INTO caixas (id) VALUES (3)");
    exec(&rt, "INSERT INTO lotes (id) VALUES (2)");
    let second = rt
        .execute_query(&format!("ASK 'E a segunda maior?' THREAD '{token}'"))
        .expect("turn 2");
    let row = &second.result.records[0];
    assert_ne!(text(row, "continuation").expect("token2"), token);
    assert_eq!(
        text(row, "final_query").expect("final_query"),
        format!("{ranking} OFFSET 1")
    );
    let trace = json(row, "reasoning");
    let steps = trace["steps"].as_array().expect("steps");
    assert_eq!(
        (
            steps.len(),
            steps[0]["tool"].as_str(),
            steps[1]["tool"].as_str()
        ),
        (2, Some("reddb_catalog"), Some("reddb_final_query"))
    );
    assert_eq!(
        json(row, "sources_flat").as_array().expect("sources")[0]["payload"]["name"].as_str(),
        Some("lotes")
    );
    let calls = stub.chat_bodies();
    assert_eq!(calls.len(), 6);
    assert!(calls[4].contains("failed validation and was not executed"));
    assert!(
        calls[2].contains("Qual collection tem mais linhas?")
            && calls[2].contains("E a segunda maior?")
            && !calls[2].contains("Caixas [^1]")
    );
}

#[test]
fn metadata_tool_stops_without_an_extra_llm_call_when_budget_is_spent() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","query":null,"tool":{"name":"reddb_find_field","arguments":{"field":"passport_number"}},"rationale":"discover schema"}"#.into(),
    ]);
    let rt = open_rt();
    exec(&rt, "CREATE TABLE travelers (id TEXT PRIMARY KEY, passport_number TEXT) WITH CONTEXT INDEX ON (id, passport_number)");
    exec(
        &rt,
        "INSERT INTO travelers (id, passport_number) VALUES ('t1', 'PT-9')",
    );
    configure_planner(&rt);
    let res = rt
        .execute_query("ASK 'find passport_number PT-9' STEPS 1 STRICT OFF")
        .expect("budget exhaustion");
    let rec = res.result.records.first().expect("row");
    assert_eq!(rec.get("budget_exhausted"), Some(&Value::Boolean(true)));
    assert_eq!(rec.get("executed_steps"), Some(&Value::Integer(0)));
    assert_eq!(rec.get("reserved_final_step"), Some(&Value::Boolean(true)));
    assert_eq!(stub.chat_bodies().len(), 1);
}

#[test]
fn multi_collection_question_executes_global_any_candidate() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","query":"SELECT * WHERE passport = 'FDD-9'","rationale":"cross-collection passport lookup"}"#.into(),
        "The passport appears in travelers and trips [^1][^2]".into(),
    ]);
    let rt = open_rt();
    seed_travelers(&rt, "('t9', 'FDD-9', 'Carol')");
    exec(&rt, "CREATE TABLE trips (id TEXT PRIMARY KEY, passport TEXT, city TEXT) WITH CONTEXT INDEX ON (id, passport, city)");
    exec(
        &rt,
        "INSERT INTO trips (id, passport, city) VALUES ('tr9', 'FDD-9', 'Lisbon')",
    );
    configure_planner(&rt);

    let res = rt
        .execute_query("ASK 'what records mention passport FDD-9?' STRICT OFF LIMIT 10")
        .expect("multi-col ASK");
    let rec = res.result.records.first().expect("row");
    assert_eq!(
        text(rec, "executed_query").as_deref(),
        Some("SELECT * WHERE passport = 'FDD-9'")
    );
    assert!(matches!(rec.get("sources_count"), Some(Value::Integer(n)) if *n >= 2));
    let flat = match rec.get("sources_flat") {
        Some(Value::Json(b)) => String::from_utf8_lossy(b).to_string(),
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("unexpected sources_flat: {other:?}"),
    };
    assert!(flat.contains("Carol") && flat.contains("Lisbon"));
}

#[test]
fn mutating_candidate_is_refused_and_never_executed() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","query":"DELETE FROM travelers WHERE passport = 'FDD-1'","rationale":"oops"}"#.into(),
    ]);
    let rt = open_rt();
    seed_travelers(&rt, "('t1', 'FDD-1', 'Alice')");
    configure_planner(&rt);
    let res = rt
        .execute_query("ASK 'delete traveler passport FDD-1' STRICT OFF")
        .expect("refusal");
    let rec = res.result.records.first().expect("row");
    assert_eq!(rec.get("refused"), Some(&Value::Boolean(true)));
    assert_eq!(text(rec, "candidate_type").as_deref(), Some("delete"));
    assert_eq!(stub.chat_bodies().len(), 1);
    assert_eq!(
        rt.execute_query("SELECT * FROM travelers WHERE passport = 'FDD-1'")
            .expect("survivors")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn ungrounded_synthesis_stops_after_planning() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"synthesis","query":null,"rationale":"summarize retrieved rows"}"#.into(),
    ]);
    let rt = open_rt();
    seed_travelers(&rt, "('t1', 'FDD-1', 'Alice')");
    configure_planner(&rt);
    let res = rt
        .execute_query("ASK 'quantum dragons volcano wibble' STRICT OFF")
        .expect("ungrounded");
    let rec = res.result.records.first().expect("row");
    assert_eq!(rec.get("no_matching_sources"), Some(&Value::Boolean(true)));
    assert!(text(rec, "answer")
        .expect("answer")
        .contains("No matching sources"));
    assert_eq!(stub.chat_bodies().len(), 1);
}

#[test]
fn synthesis_question_routes_to_rag_and_audit_records_intent() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"synthesis","query":null,"rationale":"summarise incidents"}"#.into(),
        "Two incidents were reported: an outage and a latency spike [^1]".into(),
    ]);
    let rt = open_rt();
    exec(&rt, "CREATE TABLE incidents (id TEXT PRIMARY KEY, title TEXT, day TEXT) WITH CONTEXT INDEX ON (id, title, day)");
    exec(&rt, "INSERT INTO incidents (id, title, day) VALUES ('i1', 'checkout outage', 'yesterday'), ('i2', 'latency spike', 'yesterday')");
    configure_planner(&rt);

    let res = rt
        .execute_query("ASK 'summarise the incidents from yesterday' STRICT OFF LIMIT 5")
        .expect("RAG");
    let rec = res.result.records.first().expect("row");
    assert!(
        rec.get("intent").is_none()
            && rec.get("executed_query").is_none()
            && rec.get("citations").is_some()
    );
    assert!(text(rec, "answer").expect("answer").contains("incident"));
    assert!(stub.request_count() >= 2);
    let audit = rt
        .execute_query("SELECT * FROM red.ask.audit")
        .expect("audit");
    let row = audit
        .result
        .records
        .iter()
        .find(|r| text(r, "intent").as_deref() == Some("synthesis"))
        .expect("audit");
    assert!(text(row, "executed_query").is_none());
}

#[test]
fn how_to_question_returns_answer_plus_validated_suggestion_never_executed() {
    let _env = env_lock().lock().expect("env lock");
    let plan_json = r#"{"intent":"how_to","answer":"To capture events from orders into a queue, create a work queue and backfill the existing rows into it.","suggestion":[{"rql":"CREATE QUEUE events_q WORK","rationale":"the sink queue"},{"rql":"EVENTS BACKFILL orders TO events_q","rationale":"seed history"},{"rql":"SELECT * FROM orders WHERE sku = 'WIDGET'","rationale":"inspect source rows"},{"rql":"capture the orders somehow into the queue please","rationale":"unparseable"}],"rationale":"how-to guide"}"#;
    let (stub, _g) = start_env(vec![plan_json.into()]);
    let rt = open_rt();
    exec(
        &rt,
        "CREATE TABLE orders (id TEXT PRIMARY KEY, sku TEXT) WITH CONTEXT INDEX ON (id, sku)",
    );
    exec(
        &rt,
        "INSERT INTO orders (id, sku) VALUES ('o1', 'WIDGET'), ('o2', 'GADGET')",
    );
    configure_planner(&rt);

    let res = rt
        .execute_query("ASK 'how would I capture events from orders into a queue?' STRICT OFF")
        .expect("how-to");
    let rec = res.result.records.first().expect("row");
    assert!(text(rec, "answer").expect("answer").contains("queue"));
    assert_eq!(text(rec, "intent").as_deref(), Some("how_to"));
    assert_eq!(
        (
            rec.get("executed"),
            rec.get("advisory"),
            rec.get("suggestion_count"),
            rec.get("mutating_count")
        ),
        (
            Some(&Value::Boolean(false)),
            Some(&Value::Boolean(true)),
            Some(&Value::Integer(3)),
            Some(&Value::Integer(2))
        )
    );

    let suggestion = match rec.get("suggestion") {
        Some(Value::Json(b)) => String::from_utf8_lossy(b).to_string(),
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("unexpected suggestion: {other:?}"),
    };
    for needle in [
        "CREATE QUEUE events_q WORK",
        "create_queue",
        "EVENTS BACKFILL orders TO events_q",
        "events_backfill",
        "\"mutating\":true",
        "\"mutating\":false",
        "select",
    ] {
        assert!(
            suggestion.contains(needle),
            "missing {needle} in {suggestion}"
        );
    }
    assert!(!suggestion.contains("capture the orders somehow"));
    assert_eq!(stub.chat_bodies().len(), 1);
    assert_eq!(
        rt.execute_query("SELECT * FROM orders")
            .expect("orders")
            .result
            .records
            .len(),
        2
    );
    assert!(rt.execute_query("QUEUE LEN events_q").is_err());

    let audit = rt
        .execute_query("SELECT * FROM red.ask.audit")
        .expect("audit");
    let row = audit
        .result
        .records
        .iter()
        .find(|r| text(r, "intent").as_deref() == Some("how_to"))
        .expect("audit");
    let summary = text(row, "plan_summary").expect("summary");
    for needle in ["intent=how_to", "create_queue", "events_backfill", "select"] {
        assert!(summary.contains(needle), "missing {needle} in {summary}");
    }
}

#[test]
fn plan_only_returns_intent_and_candidate_without_executing_or_synthesizing() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","query":"SELECT * FROM travelers WHERE passport = 'FDD-1'","rationale":"passport lookup"}"#.into(),
    ]);
    let rt = open_rt();
    seed_travelers(&rt, "('t1', 'FDD-1', 'Alice')");
    configure_planner(&rt);

    let res = rt
        .execute_query("ASK 'who owns passport FDD-1?' PLAN STRICT OFF")
        .expect("PLAN");
    let rec = res.result.records.first().expect("row");
    assert_eq!(
        (rec.get("plan_only"), rec.get("mutating")),
        (Some(&Value::Boolean(true)), Some(&Value::Boolean(false)))
    );
    assert_eq!(text(rec, "intent").as_deref(), Some("factual"));
    assert_eq!(
        text(rec, "candidate_query").as_deref(),
        Some("SELECT * FROM travelers WHERE passport = 'FDD-1'")
    );
    assert_eq!(text(rec, "candidate_type").as_deref(), Some("select"));
    assert!(rec.get("answer").is_none() && rec.get("name").is_none());
    assert_eq!(stub.chat_bodies().len(), 1);

    let audit = rt
        .execute_query("SELECT * FROM red.ask.audit")
        .expect("audit");
    let row = audit
        .result
        .records
        .iter()
        .find(|r| text(r, "intent").as_deref() == Some("factual"))
        .expect("audit");
    assert!(text(row, "executed_query").is_none());
}

#[test]
fn explain_ask_shows_intent_and_plan_without_executing_or_synthesizing() {
    let _env = env_lock().lock().expect("env lock");
    let (stub, _g) = start_env(vec![
        r#"{"intent":"factual","query":"SELECT * FROM travelers WHERE passport = 'FDD-1'","rationale":"passport lookup"}"#.into(),
    ]);
    let rt = open_rt();
    seed_travelers(&rt, "('t1', 'FDD-1', 'Alice')");
    configure_planner(&rt);

    let res = rt
        .execute_query("EXPLAIN ASK 'who owns passport FDD-1?' STRICT OFF")
        .expect("EXPLAIN ASK");
    let rec = res.result.records.first().expect("row");
    assert!(rec.get("plan").is_some());
    assert_eq!(text(rec, "intent").as_deref(), Some("factual"));
    assert_eq!(
        text(rec, "candidate_query").as_deref(),
        Some("SELECT * FROM travelers WHERE passport = 'FDD-1'")
    );
    assert_eq!(stub.chat_bodies().len(), 1);
}

// Scripted mock stub — sequenced chat completions + request-body capture.
struct ScriptedStub {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    requests: Arc<AtomicUsize>,
    chat_bodies: Arc<Mutex<Vec<String>>>,
    handle: Option<JoinHandle<()>>,
}

impl ScriptedStub {
    fn start(chat_responses: Vec<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("stub bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let addr = listener.local_addr().expect("local addr");
        let shutdown = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(AtomicUsize::new(0));
        let chat_bodies = Arc::new(Mutex::new(Vec::new()));
        let (s_down, s_req, s_bodies) = (
            Arc::clone(&shutdown),
            Arc::clone(&requests),
            Arc::clone(&chat_bodies),
        );
        let mut queue: VecDeque<String> = chat_responses.into();
        let mut last = "(no scripted response) [^1]".to_string();

        let handle = thread::spawn(move || {
            while !s_down.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).expect("blocking stream");
                        let (path, body) = read_request(&mut stream);
                        s_req.fetch_add(1, Ordering::Relaxed);
                        if path.contains("/embeddings") {
                            write_json_response(
                                &mut stream,
                                r#"{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2,0.3]}],"model":"mock-embedding","usage":{"prompt_tokens":1,"total_tokens":1}}"#,
                            );
                        } else {
                            s_bodies.lock().expect("bodies lock").push(body);
                            let answer = queue.pop_front().unwrap_or_else(|| last.clone());
                            last = answer.clone();
                            let message = if answer.starts_with(r#"{"tool_calls":"#) {
                                answer
                            } else {
                                let escaped = answer.replace('\\', "\\\\").replace('"', "\\\"");
                                format!(r#"{{"role":"assistant","content":"{escaped}"}}"#)
                            };
                            let payload = format!(
                                r#"{{"id":"chatcmpl-mock","object":"chat.completion","model":"mock-chat","choices":[{{"index":0,"message":{message},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":4,"completion_tokens":4,"total_tokens":8}}}}"#
                            );
                            write_json_response(&mut stream, &payload);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            shutdown,
            requests,
            chat_bodies,
            handle: Some(handle),
        }
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }
    fn request_count(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }
    fn chat_bodies(&self) -> Vec<String> {
        self.chat_bodies.lock().expect("bodies lock").clone()
    }
}

impl Drop for ScriptedStub {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_request(stream: &mut TcpStream) -> (String, String) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let (mut buf, mut out, mut expected) = ([0u8; 4096], Vec::new(), None);
    while let Ok(n) = stream.read(&mut buf) {
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
        if out.len() > 256 * 1024 {
            break;
        }
        if expected.is_none() {
            expected = http_request_len(&out);
        }
        if expected.is_some_and(|l| out.len() >= l) {
            break;
        }
    }
    let text = String::from_utf8_lossy(&out).to_string();
    let path = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string();
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (path, body)
}

fn http_request_len(bytes: &[u8]) -> Option<usize> {
    let hdr_end = bytes.windows(4).position(|w| w == b"\r\n\r\n")?;
    let mut content_len: Option<usize> = None;
    let mut chunked = false;
    for line in String::from_utf8_lossy(&bytes[..hdr_end]).lines() {
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_len = v.trim().parse().ok();
            }
            if k.eq_ignore_ascii_case("transfer-encoding")
                && v.trim().eq_ignore_ascii_case("chunked")
            {
                chunked = true;
            }
        }
    }
    if let Some(n) = content_len {
        return Some(hdr_end + 4 + n);
    }
    if chunked {
        return bytes[hdr_end + 4..]
            .windows(5)
            .position(|w| w == b"0\r\n\r\n")
            .map(|t| hdr_end + 4 + t + 5);
    }
    Some(hdr_end + 4)
}

fn write_json_response(stream: &mut TcpStream, body: &str) {
    let resp = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
    stream.write_all(resp.as_bytes()).expect("stub write");
    stream.flush().expect("stub flush");
    stream.shutdown(Shutdown::Write).expect("stub shutdown");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut drain = [0u8; 256];
    while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
}

struct EnvVarGuard {
    name: &'static str,
    previous: Option<String>,
}

impl EnvVarGuard {
    fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var(name).ok();
        std::env::set_var(name, value);
        Self { name, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(v) => std::env::set_var(self.name, v),
            None => std::env::remove_var(self.name),
        }
    }
}
