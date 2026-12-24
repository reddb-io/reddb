//! Exercise the real planner, SQL executor, citation mapping and HTTP transport
//! against a scripted provider. No external model or evaluation data required.
use super::{configure_planner, env_lock, exec, json, open_rt, text, EnvVarGuard, ScriptedStub};
use reddb_types::Value;

const PLAN: &str = r#"{"intent":"factual","query":"SELECT name FROM travelers WHERE id = 1","rationale":"find the traveler"}"#;
const DRAFT: &str = "Alice [^1]";
const ASK: &str = "ASK 'What is the status and city of traveler Alice?' STRICT OFF";

#[test]
fn two_reads_combine_independent_sources_and_preserve_the_final_query() {
    let _env = env_lock().lock().expect("env lock");
    let stub = ScriptedStub::start(vec![
        PLAN.into(),
        DRAFT.into(),
        r#"{"reads":[{"span":"status","sql":"SELECT status FROM travelers WHERE id = 1"}]}"#.into(),
        r#"{"reads":[{"span":"city","sql":"SELECT city FROM travelers WHERE id = 1"}]}"#.into(),
        r#"{"edits":[{"line":1,"text":"Alice is active in Lima","refs":[1,2,3]}]}"#.into(),
    ]);
    let _p = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _b = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _k = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _m = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main");
    let rt = open_rt();
    configure_planner(&rt);
    exec(&rt, "SET CONFIG ai.ask.evidence_review = 'chat'");
    exec(&rt, "SET CONFIG ai.ask.max_plan_steps = 3");
    exec(&rt, "CREATE TABLE travelers (id INT PRIMARY KEY, name TEXT, status TEXT, city TEXT) WITH CONTEXT INDEX ON (name, status, city)");
    exec(
        &rt,
        "INSERT INTO travelers (id, name, status, city) VALUES (1, 'Alice', 'active', 'Lima')",
    );
    let result = rt.execute_query(ASK).expect("reviewed answer");
    let record = &result.result.records[0];
    assert_eq!(
        text(record, "answer").unwrap(),
        "Alice is active in Lima [^1] [^2] [^3]"
    );
    assert_eq!(
        text(record, "final_query").unwrap(),
        "SELECT name FROM travelers WHERE id = 1"
    );
    let reasoning = json(record, "reasoning");
    assert_eq!(
        reasoning["evidence_policy"].as_str(),
        Some("final_query_and_review")
    );
    assert_eq!(reasoning["review"]["reads"].as_u64(), Some(2));
    assert_eq!(reasoning["max_plan_steps"].as_u64(), Some(3));
    assert_eq!(reasoning["executed_steps"].as_u64(), Some(3));
    let sources = json(record, "sources_flat");
    let rows = sources.as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1]["payload"]["status"].as_str(), Some("active"));
    assert_eq!(rows[2]["payload"]["city"].as_str(), Some("Lima"));
    assert_eq!(rows[2]["review"]["span"].as_str(), Some("city"));
    let citations = json(record, "citations");
    assert_eq!(citations.as_array().unwrap().len(), 3);
    for (i, citation) in citations.as_array().unwrap().iter().enumerate() {
        assert_eq!(citation["urn"], rows[i]["urn"]);
    }
    let bodies = stub.chat_bodies();
    assert_eq!(bodies.len(), 5);
    assert!(bodies[3].contains("active"));
    assert!(bodies[4].contains("Lima"));
    // The stub reports four completion tokens per chat call. The synthesis
    // and all three review calls are reported, as well as billed to the tenant.
    assert_eq!(record.get("completion_tokens"), Some(&Value::Integer(16)));
}

#[test]
fn one_step_cannot_read_again_and_invalid_edits_preserve_the_answer() {
    let _env = env_lock().lock().expect("env lock");
    let stub = ScriptedStub::start(vec![
        PLAN.into(),
        DRAFT.into(),
        r#"{"edits":[{"line":1,"text":"Unseen city","refs":[2]}]}"#.into(),
    ]);
    let _p = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _b = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _k = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _m = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main");
    let rt = open_rt();
    configure_planner(&rt);
    exec(
        &rt,
        "CREATE TABLE travelers (id INT PRIMARY KEY, name TEXT) WITH CONTEXT INDEX ON (name)",
    );
    exec(&rt, "INSERT INTO travelers (id, name) VALUES (1, 'Alice')");
    exec(&rt, "SET CONFIG ai.ask.evidence_review = 'chat'");
    exec(&rt, "SET CONFIG ai.ask.max_plan_steps = 1");
    let result = rt.execute_query(ASK).expect("base answer");
    let record = &result.result.records[0];
    assert_eq!(text(record, "answer").unwrap(), DRAFT);
    assert_eq!(
        json(record, "reasoning")["evidence_policy"].as_str(),
        Some("final_query_only")
    );
    assert_eq!(json(record, "sources_flat").as_array().unwrap().len(), 1);
    let bodies = stub.chat_bodies();
    assert_eq!(bodies.len(), 3);
    assert!(bodies[2].contains("Review this factual answer"));
}

#[test]
fn usd_budget_covers_planning_synthesis_review_and_retries_per_turn() {
    let _env = env_lock().lock().expect("env lock");
    let stub = ScriptedStub::start(vec![
        PLAN.into(),
        DRAFT.into(),
        PLAN.into(),
        PLAN.into(),
        "Alice [^99]".into(),
        PLAN.into(),
        DRAFT.into(),
        r#"{"edits":[]}"#.into(),
    ]);
    let _p = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _b = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _k = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _m = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main");
    let rt = open_rt();
    configure_planner(&rt);
    exec(
        &rt,
        "CREATE TABLE travelers (id INT PRIMARY KEY, name TEXT) WITH CONTEXT INDEX ON (name)",
    );
    exec(&rt, "INSERT INTO travelers (id, name) VALUES (1, 'Alice')");
    exec(&rt, "SET CONFIG ai.ask.evidence_review = 'chat'");
    // Synthetic rates make the four output tokens per stub call cost $0.004.
    // Ten extra microdollars cover an estimated prompt of up to 10,000 tokens.
    exec(
        &rt,
        r#"SET CONFIG ai.ask.pricing = '{"openai/synth-main":{"input":0.001,"output":1000}}'"#,
    );
    let before = stub.request_count();
    let rejected = |query: &str| {
        let error = rt.execute_query(query).expect_err("must reject");
        assert!(error.to_string().contains("budget_usd"), "{error}");
    };
    rejected(&format!("{ASK} PLAN BUDGET 0"));
    assert_eq!(stub.request_count(), before);

    // High effort cannot buy another call. An optional review can be skipped.
    let answer = rt
        .execute_query(&format!("{ASK} EFFORT HIGH BUDGET 0.008010"))
        .unwrap();
    let row = &answer.result.records[0];
    assert_eq!(text(row, "answer").as_deref(), Some(DRAFT));
    assert_eq!(row.get("budget_usd"), Some(&Value::Float(0.00801)));
    assert_eq!(row.get("budget_used_usd"), Some(&Value::Float(0.008000008)));
    assert_eq!(json(row, "reasoning")["max_plan_steps"].as_u64(), Some(3));
    let bodies = stub.chat_bodies();
    assert_eq!(bodies.len(), 2);
    for (body, limit) in bodies.iter().zip([8, 4]) {
        let request = reddb::json::from_str::<reddb::json::Value>(body).unwrap();
        assert_eq!(request["max_tokens"].as_u64(), Some(limit));
    }

    // A mandatory synthesis or a required citation retry must fail before HTTP.
    rejected(&format!("{ASK} BUDGET 0.004010 STEPS 3"));
    assert_eq!(stub.chat_bodies().len(), 3);
    rejected("ASK 'What is the status and city of traveler Alice?' BUDGET 0.008010");
    assert_eq!(stub.chat_bodies().len(), 5);

    // New turn, fresh balance. LOW still limits SQL even with spare dollars.
    let answer = rt
        .execute_query(&format!("{ASK} BUDGET 0.020000 EFFORT LOW"))
        .unwrap();
    let row = &answer.result.records[0];
    assert_eq!(json(row, "reasoning")["max_plan_steps"].as_u64(), Some(1));
    assert_eq!(row.get("budget_used_usd"), Some(&Value::Float(0.012000012)));
    assert_eq!(stub.chat_bodies().len(), 8);
}

#[test]
fn retrieval_shares_planner_spend_and_cache_hits_need_no_model_budget() {
    let _env = env_lock().lock().expect("env lock");
    let stub = ScriptedStub::start(vec![
        r#"{"intent":"synthesis","query":null,"rationale":"summarize travelers"}"#.into(),
        DRAFT.into(),
    ]);
    let _p = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _b = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _k = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _m = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main");
    let rt = open_rt();
    configure_planner(&rt);
    exec(
        &rt,
        "CREATE TABLE travelers (id INT PRIMARY KEY, name TEXT) WITH CONTEXT INDEX ON (name)",
    );
    exec(&rt, "INSERT INTO travelers (id, name) VALUES (1, 'Alice')");
    exec(
        &rt,
        r#"SET CONFIG ai.ask.pricing = '{"openai/synth-main":{"input":0.001,"output":1000}}'"#,
    );
    let query = "ASK 'Summarize travelers named Alice' STRICT OFF CACHE TTL '5m'";
    let error = rt
        .execute_query(&format!("{query} BUDGET 0.004010"))
        .expect_err("the planner has spent the available output budget");
    assert!(error.to_string().contains("budget_usd"), "{error}");
    assert_eq!(stub.chat_bodies().len(), 1);

    exec(&rt, "SET CONFIG ai.ask.planner = false");
    let first = rt.execute_query(&format!("{query} BUDGET 0.01")).unwrap();
    assert_eq!(
        text(&first.result.records[0], "answer").as_deref(),
        Some(DRAFT)
    );
    let before = stub.request_count();
    let cached = rt.execute_query(&format!("{query} BUDGET 0")).unwrap();
    let row = &cached.result.records[0];
    assert_eq!(row.get("cache_hit"), Some(&Value::Boolean(true)));
    assert_eq!(row.get("budget_used_usd"), Some(&Value::Float(0.0)));
    assert_eq!(stub.request_count(), before);
}

#[test]
fn effort_controls_planner_rounds_under_the_server_cap() {
    let _env = env_lock().lock().expect("env lock");
    let discover = r#"{"intent":"factual","query":null,"tool":{"name":"reddb_find_field","arguments":{"field":"name"}},"rationale":"find the name"}"#;
    let stub = ScriptedStub::start(vec![
        discover.into(),
        discover.into(),
        PLAN.into(),
        DRAFT.into(),
        PLAN.into(),
        DRAFT.into(),
        PLAN.into(),
        DRAFT.into(),
    ]);
    let _p = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _b = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _k = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _m = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main");
    let rt = open_rt();
    configure_planner(&rt);
    exec(&rt, "SET CONFIG ai.ask.max_plan_steps = 5");
    exec(&rt, "SET CONFIG ai.ask.effort = 'medium'");
    exec(
        &rt,
        "CREATE TABLE travelers (id INT PRIMARY KEY, name TEXT) WITH CONTEXT INDEX ON (name)",
    );
    exec(&rt, "INSERT INTO travelers (id, name) VALUES (1, 'Alice')");

    // The same proposed discovery is refused at LOW and executed at MEDIUM.
    let low = rt.execute_query(&format!("{ASK} EFFORT LOW")).unwrap();
    let record = &low.result.records[0];
    assert_eq!(record.get("budget_exhausted"), Some(&Value::Boolean(true)));
    assert_eq!(record.get("max_plan_steps"), Some(&Value::Integer(1)));
    assert_eq!(stub.chat_bodies().len(), 1);
    for (clause, limit, used) in [("", 2, 2), ("EFFORT XXHIGH", 5, 1), ("STEPS 4", 4, 1)] {
        let result = rt.execute_query(&format!("{ASK} {clause}")).unwrap();
        let record = &result.result.records[0];
        assert_eq!(text(record, "answer").as_deref(), Some(DRAFT));
        let trace = json(record, "reasoning");
        assert_eq!(trace["max_plan_steps"].as_u64(), Some(limit), "{clause}");
        assert_eq!(trace["executed_steps"].as_u64(), Some(used), "{clause}");
    }
    assert_eq!(stub.chat_bodies().len(), 8);
}

#[test]
fn systemone_never_switches_the_selected_provider() {
    let _env = env_lock().lock().expect("env lock");
    let stub = ScriptedStub::start(vec![PLAN.into(), DRAFT.into()]);
    let _p = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
    let _b = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
    let _k = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
    let _m = EnvVarGuard::set("REDDB_OPENAI_PROMPT_MODEL", "synth-main");
    let rt = open_rt();
    configure_planner(&rt);
    exec(
        &rt,
        "CREATE TABLE travelers (id INT PRIMARY KEY, name TEXT) WITH CONTEXT INDEX ON (name)",
    );
    exec(&rt, "INSERT INTO travelers (id, name) VALUES (1, 'Alice')");
    exec(&rt, "SET CONFIG ai.ask.evidence_review = 'systemone'");
    let result = rt.execute_query(ASK).expect("provider stays unchanged");
    let record = &result.result.records[0];
    assert_eq!(text(record, "answer").unwrap(), DRAFT);
    assert!(json(record, "reasoning").get("review").is_none());
    assert_eq!(stub.chat_bodies().len(), 2);
}
