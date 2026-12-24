use super::*;

fn parse(text: &str) -> Value {
    json::from_str(text).expect("valid example")
}

#[test]
fn read_is_a_single_select_anchored_to_verbatim_question_text() {
    let question = "Por que caiu a produção?";
    let read = |span: &str, sql: &str| {
        let item = crate::json!({"span": span, "sql": sql});
        read_spec(&item, question).map(|(_, s)| s)
    };
    let select = "SELECT id FROM jobs";
    assert_eq!(
        read("a produção", &format!("{select};")).as_deref(),
        Some(select)
    );
    for span in ["", " ", "produção caiu", "o custo"] {
        assert!(read(span, select).is_none());
    }
    for sql in [
        "select count(*) from jobs",
        "SELECT 'sent FROM here' AS label FROM jobs",
        "SELECT * FROM travelers JOIN trips ON travelers.passport = trips.passport",
    ] {
        assert_eq!(read("produção", sql).as_deref(), Some(sql));
    }
    for sql in [
        "DELETE FROM jobs",
        "SELECT 1",
        "SELECT id FROM jobs; DROP TABLE jobs",
        "SELECT id FROM jobs -- extra",
        "SELECT FROM",
        "SELECT FROM jobs",
        "SELECT id FROM ;",
        "SELECT 'sent FROM here'",
        "SELECT (SELECT id FROM jobs)",
        "SELECT id FROM jobs;;",
    ] {
        assert!(read("produção", sql).is_none(), "{sql}");
    }
}

#[test]
fn missing_or_partial_evidence_cannot_mint_a_citation() {
    let mut evidence = Evidence::new(&[]);
    evidence.add_read("count", "SELECT id FROM jobs", None, 256);
    evidence.add_read("count", "SELECT id FROM jobs", Some(&[]), 256);
    let mut record = super::super::UnifiedRecord::new();
    record.set("id", reddb_types::Value::Integer(1));
    evidence.add_read("count", "SELECT id FROM jobs", Some(&[record]), 1);
    assert_eq!(evidence.reads[0]["failed"].as_bool(), Some(true));
    assert_eq!(evidence.reads[2]["cut"].as_bool(), Some(true));
    assert!(evidence.rows.is_empty());
    let reply = parse(r#"{"edits":[{"line":null,"text":"Invented","refs":[1]}]}"#);
    assert!(revise("Unknown", &reply, &evidence, 0).is_none());
}

#[test]
fn only_valid_edits_publish_sources_and_citations_stay_dense() {
    let mut evidence = Evidence::new(&[parse(r#"{"payload":{"name":"Ana"}}"#)]);
    let records: Vec<_> = ["unrelated", "active"]
        .iter()
        .map(|v| {
            let mut record = super::super::UnifiedRecord::new();
            record.set("status", reddb_types::Value::text(*v));
            record
        })
        .collect();
    evidence.add_read("status", "SELECT status FROM jobs", Some(&records), 4096);
    let reply = parse(
        r#"{"edits":[
        {"line":1,"text":"Fake [^2]","refs":[1]},
        {"line":1,"text":"Bad reference","refs":[2,42]},
        {"line":1,"text":"Fractional","refs":[1.5]},
        {"line":0,"text":"Wrong line","refs":[1]},
        {"line":1,"text":"Ana is active","refs":[3,1,3]},
        {"line":1,"text":"Overwrite","refs":[2]},
        {"line":null,"text":"Confirmed","refs":[3]}
    ]}"#,
    );
    let result = revise("Ana [^1]\nDetails", &reply, &evidence, 1).unwrap();
    assert_eq!(result.edits, 2);
    assert_eq!(
        result.answer,
        "Ana is active [^1] [^2]\nDetails\n\nConfirmed [^2]"
    );
    assert_eq!(result.extra.len(), 1);
    assert_eq!(
        result.extra[0]["payload"]["status"].as_str(),
        Some("active")
    );
    assert_eq!(result.extra[0]["review"]["position"].as_u64(), Some(2));
    assert_eq!(result.extra[0]["urn"].as_str(), Some("urn:reddb:ask-row:2"));
}

#[test]
fn measured_review_needs_a_gap_or_a_contradiction_and_a_measurement() {
    let rows = [parse(r#"{"row":{"average_days":7}}"#)];
    let missing = parse(r#"{"answers":{"relevant_0":{"noul":0.65},"missing_0":{"noul":0.65}}}"#);
    let low = parse(r#"{"answers":{"relevant_0":{"noul":0.64},"missing_0":{"noul":1}}}"#);
    let wrong = parse(r#"{"answers":{"wrong_0":{"noul":0.76}}}"#);
    let draft = "It took five days";
    assert_ne!(measured_focus(&missing, &rows, draft), Value::Null);
    assert_ne!(measured_focus(&wrong, &rows, draft), Value::Null);
    assert_eq!(measured_focus(&low, &rows, draft), Value::Null);
    assert_eq!(
        measured_focus(&wrong, &[parse(r#"{"row":{"id":7}}"#)], draft),
        Value::Null
    );
    let payload = scoring_request("How long?", draft, &rows);
    assert_eq!(payload["model"].as_str(), Some(JEV));
    assert_eq!(
        payload["questions"]["missing_0"]["type"].as_str(),
        Some("noul")
    );
}
