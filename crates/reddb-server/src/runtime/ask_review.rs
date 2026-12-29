//! Optional second pass over a cited factual ASK. No planner observations enter
//! the evidence set. A review row must be read again as the caller and cited.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use super::{
    ask_cost_guard_now, call_ask_llm, duration_millis_u32, estimate_ask_cost_usd,
    estimate_prompt_tokens, planner_value_to_json, u64_to_u32_saturating, PlannerSynthesis,
};
use crate::ai::{AiConnection, AiProvider};
use crate::api::RedDBResult;
use crate::json::{self, Value};
use crate::runtime::ai::ask_planner::{NarrowedSlice, PlanBudget, PlanStep};
use crate::runtime::ai::ask_rql_planner::validate_candidate;
use crate::runtime::ai::citation_parser::parse_citations;
use crate::runtime::ai::cost_guard::{self, Settings, Usage};
use crate::runtime::ai::transport::{AiHttpRequest, AiTransport, AiTransportConfig};
use crate::runtime::statement_frame::EffectiveScope;
use crate::RedDBRuntime;

const PLAN: &str = include_str!("ai/prompts/ask_review_reads.txt");
const EDIT: &str = include_str!("ai/prompts/ask_review_edits.txt");
const JEV: &str = "typesafe/jev-1.16";
const READ_LIMITS: [usize; 2] = [4, 2];
const ROWS_PER_READ: usize = 50;
const BYTES_PER_READ: usize = 13_000;
const MAX_EDITS: usize = 8;

pub(super) struct Review<'a> {
    pub runtime: &'a RedDBRuntime,
    pub spend: &'a super::Spend,
    pub scope: &'a EffectiveScope,
    pub question: &'a str,
    pub slice: &'a NarrowedSlice,
    pub credential: Option<&'a str>,
    pub model: &'a str,
    pub settings: &'a Settings,
    pub tenant: &'a str,
}

impl Review<'_> {
    pub(super) fn run(
        &self,
        draft: &mut PlannerSynthesis,
        budget: &mut PlanBudget,
        sources: &mut Value,
        urns: &mut Vec<String>,
    ) -> RedDBResult<Option<Value>> {
        let mode = self.runtime.config_string("ai.ask.evidence_review", "off");
        // Never send rows to another provider for a decision. An existing
        // out-of-range marker must not become valid when we append sources.
        if !matches!(mode.as_str(), "chat" | "systemone")
            || (mode == "systemone" && draft.provider != AiProvider::OpenRouter)
            || draft.answer.trim().is_empty()
            || !draft.citation_result.warnings.is_empty()
            || draft.answer.contains("~~~")
            || draft.answer.contains("```")
        {
            return Ok(None);
        }
        let Value::Array(rows) = sources else {
            return Ok(None);
        };
        let mut session = Session {
            review: self,
            draft,
            started: Instant::now(),
            calls: 0,
        };
        let mut evidence = Evidence::new(rows);
        let original = rows.len();
        let mut comparisons = 0;
        if mode == "systemone" && !rows.is_empty() {
            let request = scoring_request(self.question, &session.draft.answer, &evidence.rows);
            let Some(reply) = session.ask(request.to_string_compact(), true)? else {
                return Ok(None);
            };
            let focus = measured_focus(&reply, &evidence.rows, &session.draft.answer);
            if focus != Value::Null {
                if let Some(revision) = session.edit(&evidence, original, focus)? {
                    let parsed = parse_citations(&revision.answer, original);
                    if parsed.warnings.is_empty() && !parsed.citations.is_empty() {
                        session.draft.answer = revision.answer;
                        session.draft.citation_result = parsed;
                        comparisons = revision.edits;
                    }
                }
            }
        }
        let edits = comparisons + session.augment(&mut evidence, budget, rows, urns)?;
        Ok(Some(crate::json!({
            "engine": mode, "calls": session.calls, "reads": evidence.reads.len(),
            "edits": edits, "comparison_edits": comparisons,
            "additional_sources": urns.len() - original,
        })))
    }
}

struct Session<'a, 'b> {
    review: &'a Review<'b>,
    draft: &'a mut PlannerSynthesis,
    started: Instant,
    calls: usize,
}

impl Session<'_, '_> {
    fn augment(
        &mut self,
        evidence: &mut Evidence,
        budget: &mut PlanBudget,
        rows: &mut Vec<Value>,
        urns: &mut Vec<String>,
    ) -> RedDBResult<usize> {
        let review = self.review;
        let catalog: Vec<_> = review
            .slice
            .collections
            .iter()
            .map(|c| crate::json!({"collection": c.collection, "columns": c.columns}))
            .collect();
        let mut seen = BTreeSet::new();
        for cap in READ_LIMITS {
            let limit = cap.min(budget.remaining());
            if limit == 0 {
                break;
            }
            let data = crate::json!({
                "request": review.question, "draft": self.draft.answer, "catalog": catalog,
                "rows": evidence.rows, "reads": evidence.reads, "budget": limit,
            });
            let Some(reply) = self.ask(format!("{PLAN}\n{data}"), false)? else {
                return Ok(0);
            };
            let Some(reads) = reply["reads"].as_array() else {
                return Ok(0);
            };
            let before = seen.len();
            for item in reads.iter().take(limit) {
                let Some((span, sql)) = read_spec(item, review.question) else {
                    continue;
                };
                if !seen.insert(sql.clone()) || budget.charge(PlanStep::ExploreQuery).is_err() {
                    continue;
                }
                let result = review
                    .runtime
                    .execute_planner_candidate(review.scope, &sql, &[]);
                // No raw database errors, query plans or failed results become sources.
                let records = result.as_ref().ok().map(|r| r.result.records.as_slice());
                evidence.add_read(
                    span,
                    &sql,
                    records,
                    review.settings.max_sources_bytes as usize,
                );
            }
            if seen.len() == before {
                break;
            }
        }
        if evidence.rows.is_empty() {
            return Ok(0);
        }
        let original = rows.len();
        let Some(revision) = self.edit(evidence, original, Value::Null)? else {
            return Ok(0);
        };
        let added = revision.extra.len();
        let parsed = parse_citations(&revision.answer, original + added);
        if !parsed.warnings.is_empty() || parsed.citations.is_empty() {
            return Ok(0);
        }
        rows.extend(revision.extra);
        if json::to_value(rows).to_string_compact().len()
            > review.settings.max_sources_bytes as usize
        {
            rows.truncate(original);
            return Ok(0);
        }
        for i in 1..=added {
            urns.push(format!("urn:reddb:ask-row:{}", original + i));
        }
        self.draft.answer = revision.answer;
        self.draft.citation_result = parsed;
        Ok(revision.edits)
    }

    fn edit(
        &mut self,
        evidence: &Evidence,
        original: usize,
        focus: Value,
    ) -> RedDBResult<Option<Revision>> {
        let lines: Vec<_> = self
            .draft
            .answer
            .split('\n')
            .enumerate()
            .map(|(i, text)| crate::json!({"line": i + 1, "text": text}))
            .collect();
        let data = crate::json!({
            "request": self.review.question, "lines": lines, "rows": evidence.rows,
            "reads": evidence.reads, "focus": focus,
        });
        let Some(reply) = self.ask(format!("{EDIT}\n{data}"), false)? else {
            return Ok(None);
        };
        Ok(revise(&self.draft.answer, &reply, evidence, original))
    }
    /// Even a discarded or invalid review counts against the same tenant and
    /// is included in the reported synthesis cost. Charge before parsing.
    fn ask(&mut self, prompt: String, score: bool) -> RedDBResult<Option<Value>> {
        let r = self.review;
        let now = ask_cost_guard_now();
        let tokens = estimate_prompt_tokens(&prompt);
        let remaining = Duration::from_millis(u64::from(r.settings.timeout_ms))
            .saturating_sub(self.started.elapsed());
        let mut usage = Usage {
            prompt_tokens: tokens,
            estimated_cost_usd: estimate_ask_cost_usd(tokens, r.settings.max_completion_tokens),
            ..Default::default()
        };
        let state = r.runtime.ask_daily_cost_state(r.tenant, now);
        if remaining.is_zero()
            || !matches!(
                cost_guard::evaluate(&usage, &state, r.settings, now),
                cost_guard::Decision::Allow
            )
        {
            return Ok(None);
        }
        let provider = &self.draft.provider;
        crate::runtime::ai::provider_gate::enforce(r.runtime, provider)?;
        // Optional work never displaces the cited answer. System One scores
        // supplied alternatives and has no generated completion to reserve.
        let model = if score { JEV } else { r.model };
        let output = if score {
            0
        } else {
            r.settings.max_completion_tokens
        };
        let Ok(reservation) = r.spend.reserve(provider.token(), model, tokens, output) else {
            return Ok(None);
        };
        let connection =
            crate::ai::resolve_connection_from_runtime(provider, r.credential, r.runtime)?;
        let mut config = AiTransportConfig::from_runtime(r.runtime);
        config.timeout = config.timeout.min(remaining);
        config.retry.max_attempts = 1;
        let transport = AiTransport::new(config).for_ask();
        self.calls += 1;
        let start = Instant::now();
        let mut reported = (None, None);
        let raw = if score {
            let Some(body) = systemone(transport, connection, prompt) else {
                return Ok(None);
            };
            if let Ok(response) = json::from_str::<Value>(&body) {
                let billed = &response["usage"];
                reported = (
                    billed["prompt_tokens"].as_u64(),
                    billed["completion_tokens"].as_u64(),
                );
                usage.prompt_tokens = billed["prompt_tokens"]
                    .as_u64()
                    .map(u64_to_u32_saturating)
                    .unwrap_or(tokens);
                usage.completion_tokens = billed["completion_tokens"]
                    .as_u64()
                    .map(u64_to_u32_saturating)
                    .unwrap_or(0);
            }
            body
        } else {
            let Ok(response) = call_ask_llm(
                provider,
                transport,
                connection.api_key,
                r.model.to_string(),
                prompt,
                connection.api_base,
                reservation.max_output as usize,
                self.draft.temperature,
                self.draft.seed,
                false,
                None,
            ) else {
                return Ok(None);
            };
            reported = (response.prompt_tokens, response.completion_tokens);
            usage.prompt_tokens = response
                .prompt_tokens
                .map(u64_to_u32_saturating)
                .unwrap_or(tokens);
            usage.completion_tokens = response
                .completion_tokens
                .map(u64_to_u32_saturating)
                .unwrap_or_else(|| estimate_prompt_tokens(&response.output_text));
            response.output_text
        };
        usage.elapsed_ms = duration_millis_u32(start.elapsed());
        usage.estimated_cost_usd =
            estimate_ask_cost_usd(usage.prompt_tokens, usage.completion_tokens);
        r.runtime
            .check_and_record_ask_daily_cost(r.tenant, &usage, r.settings)?;
        reservation.settle(reported.0, reported.1)?;
        self.draft.prompt_tokens = self.draft.prompt_tokens.saturating_add(usage.prompt_tokens);
        self.draft.completion_tokens = self
            .draft
            .completion_tokens
            .saturating_add(u64::from(usage.completion_tokens));
        self.draft.cost_usd += usage.estimated_cost_usd;
        Ok(json::from_str(&raw).ok())
    }
}

// The endpoint is reachable only on the already selected, gated OpenRouter
// connection. No extra provider, fallback credentials or environment key.
fn systemone(transport: AiTransport, connection: AiConnection, prompt: String) -> Option<String> {
    let url = format!("{}/systemone", connection.api_base.trim_end_matches('/'));
    let mut request = AiHttpRequest::post_json("openrouter", url, prompt).model(JEV);
    if !connection.api_key.trim().is_empty() {
        request = request.header(
            "authorization",
            format!("Bearer {}", connection.api_key.trim()),
        );
    }
    let response = crate::runtime::ai::block_on_ai(async move { transport.request(request).await })
        .ok()?
        .ok()?;
    Some(response.body)
}

struct Evidence {
    rows: Vec<Value>,
    reads: Vec<Value>,
    bytes: usize,
}

impl Evidence {
    fn new(sources: &[Value]) -> Self {
        let rows = sources
            .iter()
            .enumerate()
            .map(|(i, source)| crate::json!({"id": i + 1, "row": source["payload"]}))
            .collect();
        Self {
            rows,
            reads: Vec::new(),
            bytes: sources
                .iter()
                .map(|s| s.to_string_compact().len() + 1)
                .sum::<usize>()
                + 2,
        }
    }

    fn add_read(
        &mut self,
        span: &str,
        sql: &str,
        records: Option<&[super::UnifiedRecord]>,
        max_bytes: usize,
    ) {
        let mut room = BYTES_PER_READ.min(max_bytes.saturating_sub(self.bytes));
        let mut ids = Vec::new();
        let rows = records.unwrap_or_default();
        for (i, record) in rows.iter().take(ROWS_PER_READ).enumerate() {
            let fields = record
                .iter_fields()
                .map(|(key, v)| (key.to_string(), planner_value_to_json(v)))
                .collect();
            let id = self.rows.len() + 1;
            let entry = crate::json!({
                "id": id, "row": Value::Object(fields), "read": self.reads.len() + 1, "position": i + 1,
            });
            let bytes = entry.to_string_compact().len() + 1;
            if bytes > room {
                break;
            }
            self.bytes += bytes;
            room -= bytes;
            ids.push(id);
            self.rows.push(entry);
        }
        self.reads.push(crate::json!({
            "span": span, "sql": sql, "sources": ids, "failed": records.is_none(),
            "limited": sql.split_whitespace().any(|word| word.eq_ignore_ascii_case("limit")),
            "cut": ids.len() < rows.len(),
        }));
    }
}

fn read_spec<'a>(item: &'a Value, question: &str) -> Option<(&'a str, String)> {
    let span = item["span"].as_str()?;
    let sql = item["sql"].as_str()?.trim();
    if span.trim().is_empty()
        || !question.contains(span)
        || sql.len() > 1600
        || !sql
            .split_whitespace()
            .next()?
            .eq_ignore_ascii_case("select")
        || sql.strip_suffix(';').unwrap_or(sql).contains(';')
        || sql.contains("--")
        || sql.contains("/*")
    {
        return None;
    }
    let candidate = validate_candidate(sql).ok()?;
    (candidate.is_read_only()
        && matches!(candidate.statement_type, "select" | "join")
        && has_outer_from(&candidate.rql))
    .then_some((span, candidate.rql))
}

// RQL permits projections without a source (implicit ANY). A column named
// FROM, a string literal or a nested SELECT cannot supply the outer source.
fn has_outer_from(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};

    let mut lexer = Lexer::new(sql);
    let mut depth = 0_usize;
    let mut projected = false;
    while let Ok(item) = lexer.next_token() {
        match item.token {
            Token::Eof => break,
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::From if depth == 0 && projected => {
                return lexer
                    .next_token()
                    .is_ok_and(|next| next.token != Token::Eof);
            }
            Token::Select | Token::Distinct | Token::All => {}
            _ => projected = true,
        }
    }
    false
}

// The in-house JSON integer accessor accepts fractions by truncating them.
// Never let the model turn 1.5 into a reference to row 1.
fn index(value: &Value, len: usize) -> Option<usize> {
    let n = value.as_f64()?;
    (n >= 1.0 && n <= len as f64 && n.fract() == 0.0).then(|| n as usize - 1)
}

struct Revision {
    answer: String,
    edits: usize,
    extra: Vec<Value>,
}

/// Only the server writes citation markers. Assign a stable, dense number on
/// first use so that unreferenced rows never leave the review.
fn revise(draft: &str, reply: &Value, evidence: &Evidence, original: usize) -> Option<Revision> {
    let mut lines: Vec<_> = draft.split('\n').map(str::to_owned).collect();
    let line_count = lines.len();
    let mut replaced = BTreeSet::new();
    let mut cited = BTreeMap::new();
    let mut extra = Vec::new();
    let mut edits = 0;
    for edit in reply["edits"].as_array()?.iter().take(MAX_EDITS) {
        let line = match edit.get("line") {
            Some(Value::Null) => None,
            Some(n) => {
                let Some(i) = index(n, line_count) else {
                    continue;
                };
                if replaced.contains(&i) || lines[i].trim().is_empty() {
                    continue;
                }
                Some(i)
            }
            None => continue,
        };
        let Some(text) = edit["text"].as_str().map(str::trim) else {
            continue;
        };
        let refs = edit["refs"].as_array().unwrap_or_default();
        if refs.is_empty()
            || refs.len() > 8
            || text.is_empty()
            || text.len() > 1800
            || text.contains("[^")
            || text.contains("```")
            || text.contains("~~~")
            || text.chars().any(char::is_control)
        {
            continue;
        }
        let Some(ids) = refs
            .iter()
            .map(|v| index(v, evidence.rows.len()))
            .collect::<Option<BTreeSet<_>>>()
        else {
            continue;
        };
        let mut sentence = text.to_string();
        for id in ids {
            let marker = if id < original {
                id + 1
            } else {
                let row = &evidence.rows[id];
                let read = &evidence.reads[index(&row["read"], evidence.reads.len())?];
                *cited.entry(id).or_insert_with(|| {
                    let n = original + extra.len() + 1;
                    let origin = crate::json!({
                        "sql": read["sql"], "span": read["span"], "position": row["position"],
                        "cut": read["cut"], "limited": read["limited"],
                    });
                    extra.push(crate::json!({
                        "kind": "row", "urn": format!("urn:reddb:ask-row:{n}"),
                        "payload": row["row"], "review": origin,
                    }));
                    n
                })
            };
            sentence.push_str(&format!(" [^{marker}]"));
        }
        if let Some(i) = line {
            replaced.insert(i);
            lines[i] = sentence;
        } else {
            lines.push(format!("\n{sentence}"));
        }
        edits += 1;
    }
    (edits > 0).then(|| Revision {
        answer: lines.join("\n"),
        edits,
        extra,
    })
}

// Fixed decision questions only. Jev can prioritize a row or an assertion,
// never supply SQL, prose or a reference outside the supplied data.
const SCORE_LIMIT: usize = 16;

fn scoring_request(question: &str, draft: &str, rows: &[Value]) -> Value {
    let mut questions = json::Map::new();
    let mut add = |name, question: &str, content: &Value| {
        let instructions = crate::json!({"question": question, "content": content});
        let criteria = crate::json!({
            "true": "The supplied data directly establishes this.",
            "false": "Conflicting, incidental or insufficient evidence.",
        });
        questions.insert(
            name,
            crate::json!({"type": "noul", "instructions": instructions, "criteria": criteria}),
        );
    };
    for (i, row) in rows.iter().take(SCORE_LIMIT).enumerate() {
        add(
            format!("relevant_{i}"),
            "Is this a material comparison, cause, impact or exception for this request?",
            row,
        );
        add(
            format!("missing_{i}"),
            "Does the draft omit or distort a significant fact shown in this row?",
            row,
        );
    }
    for (i, line) in draft.split('\n').take(SCORE_LIMIT).enumerate() {
        if !line.trim().is_empty() {
            add(
                format!("wrong_{i}"),
                "Does this statement directly contradict the returned rows?",
                &crate::json!(line),
            );
        }
    }
    let state = crate::json!({"request": question, "draft": draft, "rows": rows});
    crate::json!({"model": JEV, "state": state, "questions": Value::Object(questions)})
}

fn measured_focus(response: &Value, rows: &[Value], draft: &str) -> Value {
    let yes = |key: String| {
        response["answers"]
            .get(&key)
            .and_then(|v| v["noul"].as_f64())
            .is_some_and(|p| (0.65..=1.0).contains(&p))
    };
    let mut leads = Vec::new();
    let mut measurements = Vec::new();
    for (i, row) in rows.iter().take(SCORE_LIMIT).enumerate() {
        if yes(format!("relevant_{i}")) && yes(format!("missing_{i}")) {
            leads.push(i + 1);
        }
        if let Some(fields) = row["row"].as_object() {
            let measured = fields
                .values()
                .filter(|v| v.as_f64().is_some())
                .take(2)
                .count()
                == 2
                || fields.iter().any(|(key, v)| {
                    let field = key.to_ascii_lowercase();
                    [
                        "average",
                        "avg(",
                        "count(",
                        "total",
                        "rate",
                        "ratio",
                        "since ",
                        "how_many_of_them",
                    ]
                    .iter()
                    .any(|key| field.contains(*key))
                        || v.as_str().is_some_and(|s| {
                            s.contains(", the most; next ")
                                || (s.contains("from ") && s.contains(" to "))
                        })
                });
            if measured {
                measurements.push(i + 1);
            }
        }
    }
    let suspect: Vec<_> = draft
        .split('\n')
        .take(SCORE_LIMIT)
        .enumerate()
        .filter(|(i, line)| !line.trim().is_empty() && yes(format!("wrong_{i}")))
        .map(|(i, _)| i + 1)
        .collect();
    if measurements.is_empty() || (leads.is_empty() && suspect.is_empty()) {
        return Value::Null;
    }
    crate::json!({"leads": leads, "suspect_lines": suspect, "measurements": measurements})
}

#[cfg(test)]
#[path = "ask_review_tests.rs"]
mod tests;
