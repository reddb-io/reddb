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
