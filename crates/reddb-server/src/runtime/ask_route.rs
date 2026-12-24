//! Runs the ASK router (ADR 0088): one decision, then the picked path.

use std::time::Duration;

use super::ai::ask_planner::{AskIntent, AskPlan, NarrowedSlice};
use super::ai::ask_router::{self, CollectionCard, Path, Route};
use super::ai::decision::{self, Choice, Decisions};
use super::ai::transport::{AiHttpRequest, AiRetryConfig, AiTransport, AiTransportConfig};
use super::ask_budget::Spend;
use super::statement_frame::EffectiveScope;
use super::*;
use crate::ai::{AiChatMessage, AiChatResponse, AiToolDefinition};
use crate::runtime::agent_tools::{QueryPhase, RedToolCall, RedToolExecutor, ToolExecutionProfile};
use reddb_types::Value;

/// A decision model answers in well under a second. A slow one is skipped.
const SYSTEMONE_TIMEOUT: Duration = Duration::from_secs(3);
const SAMPLE_ROWS: usize = 3;
/// Per query, so a change prompt stays within the default ASK prompt limit.
const ROWS_BYTES_MAX: usize = 1792;
/// A change answer may look at records this many times before it answers.
const LOOKS: usize = 2;
const LOOK_QUERIES: usize = 3;

type Chat<'a> = dyn Fn(&[AiChatMessage], &[AiToolDefinition]) -> RedDBResult<AiChatResponse> + 'a;

impl RedDBRuntime {
    /// Answer on a routed path. `None` means the planner answers, exactly as
    /// without a router: it is off, unsure, unavailable, or the question needs
    /// data.
    pub(super) fn execute_ask_route(
        &self,
        raw_query: &str,
        question: &str,
        scope: &EffectiveScope,
        slice: &NarrowedSlice,
        spend: &Spend,
        chat: &Chat<'_>,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let engine = self.config_string("ai.ask.router", "off");
        if !matches!(engine.as_str(), "chat" | "systemone") {
            return Ok(None);
        }
        let request = AiChatMessage::User(format!("Request: {question}"));
        let decided = self
            .ask_collection_cards(scope, slice)
            .and_then(|mut cards| {
                let decisions = if engine == "systemone" {
                    self.ask_systemone(question, scope, spend, &ask_router::questions(&cards))?
                } else {
                    let choices = self.ask_choices_within_prompt(&mut cards);
                    let menu = AiChatMessage::System(decision::chat_prompt(&choices));
                    let reply = chat(&[menu, request.clone()], &[])?;
                    decision::parse_chat(reply.output_text.as_deref().unwrap_or(""), &choices)?
                };
                Ok((cards, ask_router::route(&decisions)))
            });
        let (cards, route) = match decided {
            Ok((cards, Some(route))) => (cards, route),
            Ok((_, None)) => return Ok(None),
            Err(error) => {
                tracing::warn!(%error, engine = %engine, "ASK router skipped, the planner answers");
                return Ok(None);
            }
        };

        if let Some(answer) = ask_router::fixed_reply(&route) {
            return self
                .build_routed_reply_result(raw_query, scope, question, &route, &answer)
                .map(|result| Some(with_route(result, &route, &engine)));
        }

        let rows = if route.path == Path::Change {
            let samples = route.collections.iter().map(|name| {
                let name = name.replace('"', "\"\"");
                format!("SELECT * FROM \"{name}\" LIMIT {SAMPLE_ROWS}")
            });
            self.ask_route_rows(scope, samples)
        } else {
            Vec::new()
        };
        let mut messages = vec![
            AiChatMessage::System(ask_router::help_prompt(&route, &cards, &rows)),
            request,
        ];
        let mut text = chat(&messages, &[])?.output_text.unwrap_or_default();
        if route.path == Path::Change {
            for look in 0..LOOKS {
                let Some(queries) = ask_router::parse_look(&text, look == 0) else {
                    break;
                };
                let queries = queries.into_iter().take(LOOK_QUERIES);
                let found = self.ask_route_rows(scope, queries);
                messages.push(AiChatMessage::Assistant {
                    content: Some(text),
                    tool_calls: Vec::new(),
                });
                messages.push(AiChatMessage::User(ask_router::looked(&found)));
                text = chat(&messages, &[])?.output_text.unwrap_or_default();
            }
        }
        let Ok((mut answer, mut suggestion)) = ask_router::parse_help(&text) else {
            return Ok(None);
        };
        if answer.is_empty() && suggestion.is_empty() {
            return Ok(None);
        }
        if let Some(correction) = ask_router::correction(&suggestion) {
            messages.push(AiChatMessage::Assistant {
                content: Some(text),
                tool_calls: Vec::new(),
            });
            messages.push(AiChatMessage::User(correction));
            let corrected = chat(&messages, &[]).and_then(|reply| {
                ask_router::parse_help(reply.output_text.as_deref().unwrap_or(""))
            });
            // The first version stays when the second one brings nothing.
            if let Ok((text, statements)) = corrected {
                if !statements.is_empty() {
                    (answer, suggestion) = (text, statements);
                }
            }
        }
        let plan = AskPlan {
            intent: match route.path {
                Path::Change => AskIntent::Change,
                _ => AskIntent::HowTo,
            },
            query: None,
            tool: None,
            answer,
            suggestion,
            rationale: String::new(),
        };
        let statements = super::ai::ask_planner::validate_suggestions(&plan.suggestion);
        self.build_suggestion_envelope_result(raw_query, scope, &plan, &plan.answer, &statements)
            .map(|result| Some(with_route(result, &route, &engine)))
    }

    /// Names, columns and descriptions of what the caller can see, the word
    /// match's finds first. No row is read.
    fn ask_collection_cards(
        &self,
        scope: &EffectiveScope,
        slice: &NarrowedSlice,
    ) -> RedDBResult<Vec<CollectionCard>> {
        let _scope_guard = super::ask_pipeline::AskScopeGuard::install(self, scope);
        let text = |record: &UnifiedRecord, name: &str| match record.get(name) {
            Some(Value::Text(value)) => value.to_string(),
            _ => String::new(),
        };
        let mut cards: Vec<CollectionCard> = self
            .execute_query(
                "SELECT name, model, description FROM red.collections \
                 WHERE internal = false ORDER BY name",
            )?
            .result
            .records
            .iter()
            .map(|record| CollectionCard {
                name: text(record, "name"),
                model: text(record, "model"),
                description: text(record, "description"),
                columns: Vec::new(),
            })
            .filter(|card| {
                scope
                    .visible_collections
                    .as_ref()
                    .is_none_or(|visible| visible.contains(&card.name))
            })
            .collect();
        let found = slice.collection_names();
        cards.sort_by_key(|card| {
            found
                .iter()
                .position(|name| *name == card.name)
                .unwrap_or(found.len())
        });
        cards.truncate(ask_router::MAX_COLLECTIONS);
        let columns = self.execute_query(
            "SELECT collection, name, type FROM red.columns ORDER BY collection, name",
        )?;
        for record in &columns.result.records {
            let collection = text(record, "collection");
            if let Some(card) = cards.iter_mut().find(|card| card.name == collection) {
                card.columns
                    .push((text(record, "name"), text(record, "type")));
            }
        }
        Ok(cards)
    }

    /// The menu must fit the ASK prompt limit, so a large catalog loses its
    /// least likely collections first.
    fn ask_choices_within_prompt(&self, cards: &mut Vec<CollectionCard>) -> Vec<Choice> {
        let limit = self.ask_cost_guard_settings().max_prompt_tokens;
        loop {
            let choices = ask_router::questions(cards);
            let tokens =
                super::impl_search::estimate_prompt_tokens(&decision::chat_prompt(&choices));
            // Leave room for the question itself.
            if cards.is_empty() || tokens.saturating_add(limit / 4) <= limit {
                return choices;
            }
            cards.truncate(cards.len() * 3 / 4);
        }
    }

    fn ask_systemone(
        &self,
        question: &str,
        scope: &EffectiveScope,
        spend: &Spend,
        choices: &[Choice],
    ) -> RedDBResult<Decisions> {
        let provider =
            crate::ai::parse_provider(&self.config_string("ai.ask.router_provider", "openrouter"))?;
        super::ai::provider_gate::enforce(self, &provider)?;
        let connection = crate::ai::resolve_connection_from_runtime(&provider, None, self)?;
        let model = self.config_string("ai.ask.router_model", "typesafe/jev-1.16");
        let payload = decision::systemone_payload(&model, question, choices);
        let prompt_tokens = super::impl_search::estimate_prompt_tokens(&payload);
        // A decision model writes no text, so only its input counts.
        let reservation = spend.reserve(provider.token(), &model, prompt_tokens, 0)?;
        let mut http = AiHttpRequest::post_json(
            provider.token(),
            format!("{}/systemone", connection.api_base.trim_end_matches('/')),
            payload,
        )
        .model(model);
        if !connection.api_key.trim().is_empty() {
            http = http.header(
                "authorization",
                format!("Bearer {}", connection.api_key.trim()),
            );
        }
        let transport = AiTransport::new(AiTransportConfig {
            timeout: SYSTEMONE_TIMEOUT,
            retry: AiRetryConfig {
                max_attempts: 1,
                ..Default::default()
            },
            ..AiTransportConfig::from_runtime(self)
        });
        let response = super::ai::block_on_ai(async move { transport.request(http).await })?
            .map_err(|error| RedDBError::Query(error.to_string()))?;
        self.record_ask_decision_cost(scope, prompt_tokens)?;
        reservation.settle(None, None)?;
        decision::parse_systemone(&response.body, choices)
    }

    /// Read-only queries with their first rows, read as the caller, like any
    /// typed SELECT.
    fn ask_route_rows(
        &self,
        scope: &EffectiveScope,
        queries: impl Iterator<Item = String>,
    ) -> Vec<String> {
        let executor = RedToolExecutor::new(self, scope, ToolExecutionProfile::Ask);
        queries
            .map(|rql| {
                let call = RedToolCall::Query {
                    rql: rql.clone(),
                    params: Vec::new(),
                    purpose: "Find the records a proposed change is about".to_string(),
                    phase: QueryPhase::Explore,
                };
                match executor.execute(&call) {
                    Ok(found) => {
                        let rows = super::impl_search::planner_tool_observation(
                            &found.result,
                            ROWS_BYTES_MAX,
                        );
                        format!("{rql}: {rows}")
                    }
                    Err(error) => format!("{rql}: {error}"),
                }
            })
            .collect()
    }
}

/// Tell the client which path answered.
fn with_route(mut result: RuntimeQueryResult, route: &Route, engine: &str) -> RuntimeQueryResult {
    let json = crate::json!({
        "path": route.path.as_str(),
        "sure": route.sure,
        "engine": engine,
    });
    if let (Some(record), Ok(bytes)) = (
        result.result.records.first_mut(),
        crate::json::to_vec(&json),
    ) {
        record.set("route", Value::Json(bytes));
        result.result.columns.push("route".to_string());
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Role;
    use std::cell::RefCell;
    use std::io::{Read, Write};

    fn runtime(engine: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE tickets (id INTEGER, status TEXT)",
            "INSERT INTO tickets (id, status) VALUES (1, 'open'), (2, 'closed')",
            "CREATE TABLE payroll (id INTEGER, salary INTEGER)",
            "INSERT INTO payroll (id, salary) VALUES (1, 987654)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        rt.execute_query(&format!("SET CONFIG ai.ask.router = '{engine}'"))
            .expect("router setting");
        rt
    }

    /// Ask with canned model replies. Returns the answer record, if the router
    /// answered, and every prompt that was sent.
    fn ask(
        rt: &RedDBRuntime,
        visible: Option<&[&str]>,
        replies: &[&str],
    ) -> (Option<UnifiedRecord>, Vec<String>) {
        let spend = Spend::new(rt, None).expect("no budget");
        ask_with(rt, visible, replies, &spend)
    }

    fn ask_with(
        rt: &RedDBRuntime,
        visible: Option<&[&str]>,
        replies: &[&str],
        spend: &Spend,
    ) -> (Option<UnifiedRecord>, Vec<String>) {
        let mut scope = rt.ai_scope();
        scope.visible_collections =
            visible.map(|names| names.iter().map(|name| name.to_string()).collect());
        let sent = RefCell::new(Vec::new());
        let chat = |messages: &[AiChatMessage], _: &[AiToolDefinition]| {
            let index = sent.borrow().len();
            sent.borrow_mut().push(format!("{messages:?}"));
            let text = replies.get(index).expect("no more model calls expected");
            Ok(AiChatResponse {
                provider: "stub",
                model: "stub".into(),
                output_text: Some(text.to_string()),
                tool_calls: Vec::new(),
                prompt_tokens: None,
                completion_tokens: None,
                total_tokens: None,
                stop_reason: None,
            })
        };
        let result = rt
            .execute_ask_route(
                "ASK 'q'",
                "q",
                &scope,
                &NarrowedSlice::default(),
                spend,
                &chat,
            )
            .expect("route");
        let record = result.map(|result| result.result.records[0].clone());
        (record, sent.into_inner())
    }

    fn text(record: &UnifiedRecord, name: &str) -> String {
        match record.get(name) {
            Some(Value::Text(value)) => value.to_string(),
            Some(Value::Json(bytes)) => String::from_utf8_lossy(bytes).to_string(),
            other => panic!("{name}: {other:?}"),
        }
    }

    fn count(rt: &RedDBRuntime, table: &str) -> usize {
        rt.execute_query(&format!("SELECT id FROM {table}"))
            .expect("count")
            .result
            .records
            .len()
    }

    #[test]
    fn the_router_is_off_by_default_and_calls_nothing() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        let (record, sent) = ask(&rt, None, &[]);
        assert!(record.is_none() && sent.is_empty());
    }

    #[test]
    fn data_questions_and_broken_decisions_go_to_the_planner() {
        let rt = runtime("chat");
        for reply in [r#"{"path":"data"}"#, "no idea", r#"{"path":"delete"}"#] {
            let (record, sent) = ask(&rt, None, &[reply]);
            assert!(record.is_none() && sent.len() == 1, "{reply}");
        }
    }

    #[test]
    fn how_to_answers_are_corrected_once_and_never_run() {
        let rt = runtime("chat");
        let (record, sent) = ask(
            &rt,
            None,
            &[
                r#"{"path":"how_to","help":["queues"]}"#,
                r#"{"answer":"Make one.","statements":["MAKE QUEUE jobs"]}"#,
                r#"{"answer":"Create it.","statements":["CREATE QUEUE jobs"]}"#,
            ],
        );
        let record = record.expect("routed");
        assert_eq!(text(&record, "answer"), "Create it.\n\nCREATE QUEUE jobs;");
        assert_eq!(text(&record, "intent"), "how_to");
        assert!(text(&record, "route").contains(r#""engine":"chat""#));
        assert!(
            sent[1].contains("CREATE QUEUE"),
            "the help page is in the prompt"
        );
        assert!(sent[2].contains("MAKE QUEUE jobs ->"), "{}", sent[2]);
        assert!(rt.db().store().get_collection("jobs").is_none());
    }

    #[test]
    fn a_change_request_returns_statements_and_changes_nothing() {
        let rt = runtime("chat");
        let (record, sent) = ask(
            &rt,
            None,
            &[
                r#"{"path":"change","use":["tickets"]}"#,
                r#"{"answer":"Removes them.","statements":["DELETE FROM tickets WHERE status = 'open'"]}"#,
            ],
        );
        let record = record.expect("routed");
        assert_eq!(text(&record, "intent"), "change");
        assert!(text(&record, "suggestion").contains(r#""mutating":true"#));
        assert_eq!(record.get("executed"), Some(&Value::Boolean(false)));
        assert!(sent[1].contains("closed"), "a change sees current rows");
        assert!(
            !sent[1].contains("987654"),
            "only of the picked collections"
        );
        assert_eq!(count(&rt, "tickets"), 2);
    }

    #[test]
    fn a_change_looks_records_up_before_it_answers() {
        let rt = runtime("chat");
        rt.execute_query("INSERT INTO tickets (id, status) VALUES (3, 'open'), (18, 'late')")
            .expect("rows");
        let (record, sent) = ask(
            &rt,
            None,
            &[
                r#"{"path":"change","use":["tickets"]}"#,
                r#"{"look":["SELECT id, status FROM tickets WHERE id = 18","DELETE FROM tickets"]}"#,
                r#"{"answer":"Closes it.","statements":["UPDATE tickets SET status = 'closed' WHERE id = 18"]}"#,
            ],
        );
        assert!(text(&record.expect("routed"), "suggestion").contains("id = 18"));
        let looked_up = sent[2].split("Rows you looked up").nth(1).expect("a look");
        assert!(looked_up.contains("late"), "{looked_up}");
        assert_eq!(count(&rt, "tickets"), 4, "a look cannot write");
    }

    #[test]
    fn a_change_cannot_call_a_record_missing_without_looking() {
        let rt = runtime("chat");
        let (record, sent) = ask(
            &rt,
            None,
            &[
                r#"{"path":"change","use":["tickets"]}"#,
                r#"{"answer":"Ticket 18 does not exist.","statements":[]}"#,
                r#"{"look":["SELECT id FROM tickets WHERE id = 18"]}"#,
                r#"{"answer":"I found no ticket 18.","statements":[]}"#,
            ],
        );
        assert!(text(&record.expect("routed"), "answer").starts_with("I found no ticket 18."));
        assert!(sent[2].contains("Nothing was looked up yet"), "{}", sent[2]);
        assert!(sent[3].contains(r#"\"rows\":[]"#), "{}", sent[3]);
    }

    #[test]
    fn hidden_collections_never_reach_the_model() {
        let rt = runtime("chat");
        let (record, sent) = ask(
            &rt,
            Some(&["tickets"]),
            &[
                r#"{"path":"change","use":["payroll","tickets"]}"#,
                r#"{"answer":"Which ticket?","statements":[]}"#,
                r#"{"answer":"Which ticket?","statements":[]}"#,
            ],
        );
        assert!(record.is_some());
        for prompt in &sent {
            assert!(prompt.contains("tickets"), "{prompt}");
            assert!(
                !prompt.contains("payroll") && !prompt.contains("987654"),
                "{prompt}"
            );
        }
    }

    #[test]
    fn a_change_reads_rows_as_the_caller() {
        let rt = runtime("chat");
        for sql in [
            "CREATE TABLE notes (id INTEGER, owner TEXT, body TEXT)",
            "INSERT INTO notes (id, owner, body) VALUES (1, 'alice', 'hers'), (2, 'bob', 'private')",
            "CREATE POLICY own_notes ON notes FOR SELECT USING (owner = CURRENT_USER())",
            "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        // The catalog answers users of a tenant, and administrators.
        crate::runtime::impl_core::set_current_tenant("acme".into());
        crate::runtime::impl_core::set_current_auth_identity("alice".into(), Role::Read);
        let (record, sent) = ask(
            &rt,
            None,
            &[
                r#"{"path":"change","use":["notes"]}"#,
                r#"{"look":["SELECT * FROM notes"]}"#,
                r#"{"answer":"Which note?","statements":[]}"#,
            ],
        );
        crate::runtime::impl_core::clear_current_auth_identity();
        crate::runtime::impl_core::clear_current_tenant();
        assert!(record.is_some(), "{sent:?}");
        assert!(sent[1].contains("hers"), "{}", sent[1]);
        assert!(sent[2].contains("Rows you looked up"), "{}", sent[2]);
        assert!(!sent[2].contains("private"), "{}", sent[2]);
    }

    #[test]
    fn no_row_is_sent_with_the_decision() {
        let rt = runtime("chat");
        let (_, sent) = ask(&rt, None, &[r#"{"path":"secret"}"#]);
        assert_eq!(sent.len(), 1, "a fixed reply needs no second call");
        assert!(sent[0].contains("payroll") && sent[0].contains("salary"));
        assert!(!sent[0].contains("987654") && !sent[0].contains("'open'"));
    }

    /// Serve one HTTP reply and hand back the request.
    fn serve_once(reply: &'static str) -> (String, std::thread::JoinHandle<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let base = format!("http://{}/v1", listener.local_addr().expect("address"));
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            stream
                .set_read_timeout(Some(Duration::from_millis(200)))
                .expect("timeout");
            let (mut request, mut buffer) = (Vec::new(), [0_u8; 4096]);
            while let Ok(read @ 1..) = stream.read(&mut buffer) {
                request.extend_from_slice(&buffer[..read]);
            }
            let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close";
            write!(
                stream,
                "{head}\r\ncontent-length: {}\r\n\r\n{reply}",
                reply.len()
            )
            .expect("reply");
            String::from_utf8_lossy(&request).to_string()
        });
        (base, server)
    }

    #[test]
    fn a_decision_model_answers_over_systemone() {
        let rt = runtime("systemone");
        let (base, server) = serve_once(
            r#"{"answers":{"path":{"probabilities":{"other":0.93,"data":0.07}},"language":{"probabilities":{"pt":0.9,"en":0.1}}}}"#,
        );
        for sql in [
            "SET CONFIG ai.ask.router_provider = 'ollama'".to_string(),
            format!("SET CONFIG ai.providers.ollama.base_url = '{base}'"),
        ] {
            rt.execute_query(&sql).expect("setting");
        }
        let spend = Spend::new(&rt, Some(1_000_000)).expect("budget");
        let (record, sent) = ask_with(&rt, None, &[], &spend);
        assert!(sent.is_empty(), "no chat model is needed");
        assert!(spend.used_usd() > 0.0, "the decision counts in the budget");
        let record = record.expect("routed");
        assert!(text(&record, "answer").contains("deste banco"));
        assert!(text(&record, "route").contains(r#""engine":"systemone""#));
        let request = server.join().expect("server");
        assert!(request.starts_with("POST /v1/systemone"), "{request}");
        assert!(request.contains("typesafe/jev-1.16"), "{request}");
    }

    #[test]
    fn a_decision_that_does_not_fit_the_budget_is_not_sent() {
        let rt = runtime("systemone");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let address = listener.local_addr().expect("address");
        for sql in [
            "SET CONFIG ai.ask.router_provider = 'ollama'".to_string(),
            format!("SET CONFIG ai.providers.ollama.base_url = 'http://{address}/v1'"),
        ] {
            rt.execute_query(&sql).expect("setting");
        }
        let spend = Spend::new(&rt, Some(1)).expect("budget");
        let (record, sent) = ask_with(&rt, None, &[], &spend);
        assert!(record.is_none() && sent.is_empty());
        assert!(listener.accept().is_err(), "no request was sent");
    }

    #[test]
    fn an_unreachable_decision_model_leaves_the_question_to_the_planner() {
        let rt = runtime("systemone");
        for sql in [
            "SET CONFIG ai.ask.router_provider = 'ollama'",
            "SET CONFIG ai.providers.ollama.base_url = 'http://127.0.0.1:9/v1'",
        ] {
            rt.execute_query(sql).expect("setting");
        }
        let (record, sent) = ask(&rt, None, &[]);
        assert!(record.is_none() && sent.is_empty());
    }
}
