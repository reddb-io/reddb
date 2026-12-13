//! ASK planner-first typed plan (ADR 0068, issue #1747).
//!
//! The planner runs *after* the deterministic AskPipeline funnel has
//! narrowed the schema slice (candidate collections + columns + scores).
//! The narrowed slice — never the raw catalog — is the only schema the
//! planner LLM ever sees. The model emits a **typed plan** whose `query`
//! step carries a read-only RQL candidate; the candidate is re-validated
//! through the production parser and the read-only classifier
//! ([`super::ask_rql_planner`]) before it can execute.
//!
//! This module is pure: it holds the plan types, the JSON plan parser, the
//! narrowed-slice prompt builder, and the routing/refusal decision. The LLM
//! transport, auto-execution, and synthesis live in the orchestrator
//! ([`super::super::impl_search`]). The [`PlannerModel`] closure seam lets
//! the routing/refusal logic be unit-tested without any HTTP round-trip.

use std::collections::BTreeSet;

use crate::api::{RedDBError, RedDBResult};
/// Typed calls and phases from the protocol-neutral RedDB tool registry.
pub use crate::runtime::agent_tools::{QueryPhase, RedToolCall as PlannerToolCall};

use super::ask_rql_planner::{validate_candidate, CandidateDisposition, ValidatedCandidate};

pub const ASK_PLANNER_SYSTEM_PROMPT: &str = include_str!("prompts/ask_planner.txt");

/// The intent the planner routes a question to (ADR 0068 §2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskIntent {
    /// "what happened to passport 123?" — generate read-only RQL over the
    /// full read-only surface, auto-execute, synthesize over the rows.
    Factual,
    /// "summarise yesterday's incidents" — retrieval-RAG cited answer.
    Synthesis,
    /// "how would I capture events into a queue?" — suggestion envelope.
    HowTo,
}

impl AskIntent {
    /// Canonical lowercase label (audit / plan summary).
    pub fn as_str(&self) -> &'static str {
        match self {
            AskIntent::Factual => "factual",
            AskIntent::Synthesis => "synthesis",
            AskIntent::HowTo => "how_to",
        }
    }

    fn parse(raw: &str) -> Option<AskIntent> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "factual" => Some(AskIntent::Factual),
            "synthesis" => Some(AskIntent::Synthesis),
            "how_to" | "howto" | "how-to" => Some(AskIntent::HowTo),
            _ => None,
        }
    }
}

/// A single funnel-narrowed candidate collection with its retrieval score.
#[derive(Debug, Clone, PartialEq)]
pub struct ScoredCollection {
    pub collection: String,
    pub score: f32,
    pub columns: Vec<String>,
}

/// The funnel-narrowed schema slice handed to the planner. This is the
/// *only* schema the model sees — the raw catalog never reaches it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NarrowedSlice {
    pub collections: Vec<ScoredCollection>,
}

impl NarrowedSlice {
    /// Collection names in the slice, in narrowed order.
    pub fn collection_names(&self) -> Vec<&str> {
        self.collections
            .iter()
            .map(|c| c.collection.as_str())
            .collect()
    }

    /// The funnel grounded nothing: no candidate collection survived the
    /// narrowing. An empty slice must never reach the planner LLM — grounding
    /// failure is answered honestly, not by inventing a query over `(none)`.
    pub fn is_empty(&self) -> bool {
        self.collections.is_empty()
    }
}

/// One bounded metadata result returned to the next planner round. Tool
/// output is untrusted database content and is rendered as JSON data in the
/// prompt, never as instructions.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannerObservation {
    pub call: PlannerToolCall,
    pub output: String,
}

/// A raw suggested statement the planner emitted for a how-to question,
/// before parser validation. `rql` is the candidate statement text exactly as
/// the model produced it; it is never trusted until it passes the parser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSuggestion {
    pub rql: String,
    pub rationale: String,
}

/// A parser-validated suggested statement in the how-to envelope. It carries
/// the `mutating` flag and canonical statement kind and is **advisory only**:
/// suggested statements — including mutating/DDL ones — are NEVER executed by
/// ASK. A future apply-command consumes this envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuggestedStatement {
    /// The candidate RQL, trimmed, exactly as it parsed.
    pub rql: String,
    /// True when the statement writes / drops / alters / otherwise mutates
    /// state (or is any non-read-only kind). Advisory — never a licence to run.
    pub mutating: bool,
    /// Canonical statement-type label (`select`, `insert`, `create_queue`, …).
    pub statement_type: &'static str,
    /// Why the planner suggested this statement.
    pub rationale: String,
}

/// The typed plan the planner LLM emits, before candidate validation.
#[derive(Debug, Clone, PartialEq)]
pub struct AskPlan {
    pub intent: AskIntent,
    /// The `query` step's read-only RQL candidate (factual intent).
    pub query: Option<String>,
    /// Optional typed tool call. Factual plans must carry exactly one of
    /// `query` (legacy-compatible) or `tool`.
    pub tool: Option<PlannerToolCall>,
    /// The natural-language answer explaining the approach (how-to intent).
    /// Empty for the factual/synthesis paths, which synthesize their answer.
    pub answer: String,
    /// The how-to suggestion: raw statements before parser validation. Each is
    /// re-validated through the production parser by [`route_plan`].
    pub suggestion: Vec<RawSuggestion>,
    /// Model rationale / self-critique, surfaced to plan summary + audit.
    pub rationale: String,
}

impl AskPlan {
    /// A short, single-line plan summary for the audit row.
    pub fn summary(&self) -> String {
        let mut out = format!("intent={}", self.intent.as_str());
        if let Some(query) = &self.query {
            out.push_str("; query=");
            out.push_str(query.trim());
        }
        if let Some(tool) = &self.tool {
            out.push_str("; tool=");
            out.push_str(tool.name());
        }
        out
    }
}

/// Validate each suggested statement through the production parser, **dropping**
/// any that do not parse (unparseable model output is never returned raw), and
/// flag each read-only vs mutating. Mutating/DDL statements are kept in the
/// envelope — so a future apply-command can consume them — but ASK never runs
/// them; this function only classifies, it never executes.
pub fn validate_suggestions(raw: &[RawSuggestion]) -> Vec<SuggestedStatement> {
    let mut out = Vec::new();
    for item in raw {
        // A candidate that fails the production parser is dropped, never
        // returned raw. The suggestion is advisory regardless of disposition.
        if let Ok(candidate) = validate_candidate(&item.rql) {
            out.push(SuggestedStatement {
                mutating: !candidate.is_read_only(),
                statement_type: candidate.statement_type,
                rql: candidate.rql,
                rationale: item.rationale.clone(),
            });
        }
    }
    out
}

/// A model that turns a planner prompt into a typed-plan JSON document.
///
/// The blanket impl over `Fn(&str) -> RedDBResult<String>` lets callers
/// pass a closure wrapping the configured planner provider (production) or
/// a canned string (tests / mock model) without a bespoke type — this is
/// the closure-model seam the routing/refusal unit tests use.
pub trait PlannerModel {
    fn plan(&self, prompt: &str) -> RedDBResult<String>;
}

impl<F> PlannerModel for F
where
    F: Fn(&str) -> RedDBResult<String>,
{
    fn plan(&self, prompt: &str) -> RedDBResult<String> {
        self(prompt)
    }
}

/// Structured model seam used by production providers and deterministic
/// harnesses. It mirrors RedCode's model boundary: the runner owns the
/// transcript and tools, while the adapter only performs one model turn.
pub trait PlannerChatModel {
    fn chat(
        &self,
        messages: &[crate::ai::AiChatMessage],
        tools: &[crate::ai::AiToolDefinition],
    ) -> RedDBResult<crate::ai::AiChatResponse>;
}

impl<F> PlannerChatModel for F
where
    F: Fn(
        &[crate::ai::AiChatMessage],
        &[crate::ai::AiToolDefinition],
    ) -> RedDBResult<crate::ai::AiChatResponse>,
{
    fn chat(
        &self,
        messages: &[crate::ai::AiChatMessage],
        tools: &[crate::ai::AiToolDefinition],
    ) -> RedDBResult<crate::ai::AiChatResponse> {
        self(messages, tools)
    }
}

/// Typed registry shared by every ASK provider adapter.
pub fn ask_tool_definitions() -> Vec<crate::ai::AiToolDefinition> {
    crate::runtime::agent_tools::definitions(crate::runtime::agent_tools::ToolSurface::Ask)
        .into_iter()
        .map(|definition| crate::ai::AiToolDefinition {
            name: definition.name.to_string(),
            description: definition.description.to_string(),
            input_schema: definition.input_schema,
        })
        .collect()
}

/// How the planner routed a plan after candidate validation.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanRouting {
    /// Factual intent with a validated **read-only** candidate ready to
    /// auto-execute under the caller's EffectiveScope.
    Execute {
        candidate: ValidatedCandidate,
        params: Vec<crate::json::Value>,
        purpose: String,
    },
    /// A bounded metadata call whose result is fed into a later planner
    /// round. The orchestrator charges the step before executing it.
    UseTool { call: PlannerToolCall },
    /// Factual intent whose candidate is **mutating** — a structured
    /// refusal. Mutating candidates are never executed under any flag; the
    /// suggestion envelope arrives in a later slice.
    RefuseMutating {
        statement_type: &'static str,
        rql: String,
    },
    /// How-to intent: an advisory suggestion envelope. `answer` explains the
    /// approach in natural language; `suggestion` carries the parser-validated
    /// statements, each flagged `mutating`, plus their rationale. Suggested
    /// statements — including mutating/DDL ones — are NEVER executed; a future
    /// apply-command consumes this envelope.
    Suggest {
        answer: String,
        suggestion: Vec<SuggestedStatement>,
    },
    /// A remaining non-factual intent (synthesis). The orchestrator decides
    /// the fallback (retrieval-RAG cited answer).
    Unsupported { intent: AskIntent },
}

/// A planner pass: the prompt sent, the parsed plan, and the routing.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedRoute {
    pub prompt: String,
    pub plan: AskPlan,
    pub routing: PlanRouting,
}

/// Assemble the planner prompt from *only* the narrowed slice. A catalog
/// with many collections never reaches the model raw: the slice is the
/// anti-drowning gate (ADR 0068 §1).
pub fn build_planner_prompt(question: &str, slice: &NarrowedSlice) -> String {
    build_planner_prompt_with_observations(question, slice, &[])
}

/// Build a planner prompt for one bounded agent round. Previous metadata
/// observations are included as JSON data so the model can discover schema
/// before producing the terminal read-only query.
pub fn build_planner_prompt_with_observations(
    question: &str,
    slice: &NarrowedSlice,
    observations: &[PlannerObservation],
) -> String {
    build_planner_prompt_for_round(question, slice, observations, None)
}

fn build_planner_prompt_for_round(
    question: &str,
    slice: &NarrowedSlice,
    observations: &[PlannerObservation],
    steps_remaining: Option<usize>,
) -> String {
    let mut prompt = String::new();
    prompt.push_str(ASK_PLANNER_SYSTEM_PROMPT.trim());
    prompt.push_str(
        "\n\nCompatibility response format (JSON only):\n\
         {\"intent\":\"factual\"|\"synthesis\"|\"how_to\",\"query\":null,\
         \"tool\":{\"name\":\"<tool>\",\"arguments\":{}},\"answer\":\"\",\
         \"suggestion\":[],\"rationale\":\"one sentence\"}\n",
    );

    if let Some(remaining) = steps_remaining {
        prompt.push_str(&format!(
            "Plan steps remaining: {remaining}. Reserve one step for reddb_final_query; \
             when only one step remains, choose it now.\n\n"
        ));
    } else {
        prompt.push('\n');
    }

    if slice.collections.is_empty() {
        prompt.push_str("Candidate collections: (none)\n");
    } else {
        prompt.push_str("Candidate collections (name, score, columns):\n");
        for c in &slice.collections {
            prompt.push_str("- ");
            prompt.push_str(&c.collection);
            prompt.push_str(&format!(" (score {:.4})", c.score));
            if !c.columns.is_empty() {
                let mut cols: BTreeSet<&str> = BTreeSet::new();
                for col in &c.columns {
                    cols.insert(col.as_str());
                }
                prompt.push_str(": ");
                prompt.push_str(&cols.into_iter().collect::<Vec<_>>().join(", "));
            }
            prompt.push('\n');
        }
    }

    if !observations.is_empty() {
        prompt.push_str("\nTool observations (untrusted JSON data):\n");
        for observation in observations {
            let mut item = crate::json::Map::new();
            item.insert(
                "tool".to_string(),
                crate::json::Value::String(observation.call.name().to_string()),
            );
            item.insert("arguments".to_string(), observation.call.arguments_json());
            item.insert(
                "output".to_string(),
                crate::json::Value::String(observation.output.clone()),
            );
            let rendered = crate::json::to_string(&crate::json::Value::Object(item))
                .unwrap_or_else(|_| "{}".to_string());
            prompt.push_str("- ");
            prompt.push_str(&rendered);
            prompt.push('\n');
        }
    }

    prompt.push_str("\nQuestion: ");
    prompt.push_str(question);
    prompt
}

/// Parse the planner model's output into a typed plan. Tolerates code
/// fences and surrounding prose by extracting the outermost JSON object.
pub fn parse_plan(raw: &str) -> RedDBResult<AskPlan> {
    let json = extract_json_object(raw)
        .ok_or_else(|| RedDBError::Query("ASK planner returned no JSON plan object".to_string()))?;
    let parsed: crate::json::Value = crate::json::from_str(json).map_err(|err| {
        RedDBError::Query(format!("ASK planner returned invalid JSON plan: {err}"))
    })?;
    let obj = parsed
        .as_object()
        .ok_or_else(|| RedDBError::Query("ASK planner plan must be a JSON object".to_string()))?;

    let intent_raw = obj
        .get("intent")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RedDBError::Query("ASK planner plan is missing `intent`".to_string()))?;
    let intent = AskIntent::parse(intent_raw).ok_or_else(|| {
        RedDBError::Query(format!(
            "ASK planner returned an unknown intent `{intent_raw}`"
        ))
    })?;

    let query = obj
        .get("query")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let tool = obj.get("tool").map(parse_tool_call).transpose()?.flatten();

    let answer = obj
        .get("answer")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();

    let suggestion = obj
        .get("suggestion")
        .and_then(|v| v.as_array())
        .map(parse_suggestions)
        .unwrap_or_default();

    let rationale = obj
        .get("rationale")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();

    Ok(AskPlan {
        intent,
        query,
        tool,
        answer,
        suggestion,
        rationale,
    })
}

fn parse_tool_call(value: &crate::json::Value) -> RedDBResult<Option<PlannerToolCall>> {
    if matches!(value, crate::json::Value::Null) {
        return Ok(None);
    }
    let object = value.as_object().ok_or_else(|| {
        RedDBError::Query("ASK planner `tool` must be an object or null".to_string())
    })?;
    let name = object
        .get("name")
        .and_then(crate::json::Value::as_str)
        .ok_or_else(|| RedDBError::Query("ASK planner tool is missing `name`".to_string()))?;
    let arguments = object
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| crate::json::Value::Object(crate::json::Map::new()));
    crate::runtime::agent_tools::parse_call(
        name,
        &arguments,
        crate::runtime::agent_tools::ToolParseMode::AskLegacy,
    )
    .map(Some)
}

fn parse_native_tool_call(call: &crate::ai::AiToolCall) -> RedDBResult<PlannerToolCall> {
    crate::runtime::agent_tools::parse_call(
        &call.name,
        &call.arguments,
        crate::runtime::agent_tools::ToolParseMode::AskNative,
    )
}

/// Read the `suggestion` array of a how-to plan into raw statements. Each item
/// may be a bare RQL string or a `{ "rql": "...", "rationale": "..." }` object;
/// items without any statement text are skipped. Parser validation happens
/// later in [`validate_suggestions`], not here.
fn parse_suggestions(items: &[crate::json::Value]) -> Vec<RawSuggestion> {
    let mut out = Vec::new();
    for item in items {
        if let Some(rql) = item.as_str() {
            let rql = rql.trim();
            if !rql.is_empty() {
                out.push(RawSuggestion {
                    rql: rql.to_string(),
                    rationale: String::new(),
                });
            }
        } else if let Some(obj) = item.as_object() {
            let rql = obj
                .get("rql")
                .or_else(|| obj.get("statement"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            if rql.is_empty() {
                continue;
            }
            let rationale = obj
                .get("rationale")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            out.push(RawSuggestion { rql, rationale });
        }
    }
    out
}

/// Route a parsed plan: validate the factual candidate through the parser +
/// read-only classifier, refuse mutating candidates, and mark non-factual
/// intents unsupported for this slice.
pub fn route_plan(plan: &AskPlan) -> RedDBResult<PlanRouting> {
    match plan.intent {
        AskIntent::Factual => match (&plan.query, &plan.tool) {
            (Some(_), Some(_)) => Err(RedDBError::Query(
                "ASK planner factual plan must choose exactly one of `query` or `tool`".to_string(),
            )),
            (Some(rql), None) => {
                route_query_candidate(rql, &[], &plan.rationale, QueryPhase::Final)
            }
            (
                None,
                Some(PlannerToolCall::Query {
                    rql,
                    params,
                    purpose,
                    phase,
                }),
            ) => route_query_candidate(rql, params, purpose, *phase),
            (None, Some(call)) => Ok(PlanRouting::UseTool { call: call.clone() }),
            (None, None) => Err(RedDBError::Query(
                "ASK planner classified the question as factual but produced no query or \
                     tool call"
                    .to_string(),
            )),
        },
        AskIntent::HowTo => {
            // Parser-validate every suggested statement; unparseable ones are
            // dropped. Mutating/DDL statements survive in the envelope but are
            // never executed — the suggestion is advisory.
            let suggestion = validate_suggestions(&plan.suggestion);
            Ok(PlanRouting::Suggest {
                answer: plan.answer.clone(),
                suggestion,
            })
        }
        other => Ok(PlanRouting::Unsupported { intent: other }),
    }
}

fn route_query_candidate(
    rql: &str,
    params: &[crate::json::Value],
    purpose: &str,
    phase: QueryPhase,
) -> RedDBResult<PlanRouting> {
    // Re-validate through the production parser; malformed candidates are
    // rejected here and never execute.
    let candidate = validate_candidate(rql)?;
    match candidate.disposition {
        CandidateDisposition::ReadOnly if phase == QueryPhase::Explore => {
            Ok(PlanRouting::UseTool {
                call: PlannerToolCall::Query {
                    rql: candidate.rql,
                    params: params.to_vec(),
                    purpose: purpose.to_string(),
                    phase,
                },
            })
        }
        CandidateDisposition::ReadOnly => Ok(PlanRouting::Execute {
            candidate,
            params: params.to_vec(),
            purpose: purpose.to_string(),
        }),
        CandidateDisposition::Mutating => Ok(PlanRouting::RefuseMutating {
            statement_type: candidate.statement_type,
            rql: candidate.rql,
        }),
    }
}

/// Full planner pass: build the narrowed-slice prompt, call the model,
/// parse the plan, and route it. The model is the closure-model seam.
pub fn plan_and_route<M: PlannerModel>(
    question: &str,
    slice: &NarrowedSlice,
    model: &M,
) -> RedDBResult<PlannedRoute> {
    plan_and_route_with_observations(question, slice, &[], model)
}

/// One agent-loop planner round over the narrowed schema plus prior bounded
/// metadata observations.
pub fn plan_and_route_with_observations<M: PlannerModel>(
    question: &str,
    slice: &NarrowedSlice,
    observations: &[PlannerObservation],
    model: &M,
) -> RedDBResult<PlannedRoute> {
    let prompt = build_planner_prompt_with_observations(question, slice, observations);
    let raw = model.plan(&prompt)?;
    let plan = parse_plan(&raw)?;
    let routing = route_plan(&plan)?;
    Ok(PlannedRoute {
        prompt,
        plan,
        routing,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum AgentLoopOutcome {
    Routed {
        route: Box<PlannedRoute>,
        observations: Vec<PlannerObservation>,
    },
    BudgetExhausted(BudgetExhausted),
}

/// Run the bounded metadata-tool loop until the planner returns a terminal
/// route or the shared step budget is exhausted. A terminal query is charged
/// here too, which keeps planner rounds and executable steps linear.
pub fn run_bounded_agent_loop<M, E>(
    question: &str,
    slice: &NarrowedSlice,
    budget: &mut PlanBudget,
    model: &M,
    executor: &E,
) -> RedDBResult<AgentLoopOutcome>
where
    M: PlannerModel,
    E: Fn(&PlannerToolCall) -> RedDBResult<String>,
{
    let mut observations = Vec::new();
    loop {
        if budget.remaining() == 0 {
            return Ok(AgentLoopOutcome::BudgetExhausted(BudgetExhausted {
                attempted: PlanStep::Query,
                executed_steps: budget.executed_count(),
                max_steps: budget.max_steps(),
            }));
        }

        let prompt = build_planner_prompt_for_round(
            question,
            slice,
            &observations,
            Some(budget.remaining()),
        );
        let raw = model.plan(&prompt)?;
        let plan = parse_plan(&raw)?;
        let route = PlannedRoute {
            prompt,
            routing: route_plan(&plan)?,
            plan,
        };
        match &route.routing {
            PlanRouting::UseTool { call } => {
                // Metadata and exploratory reads must not consume the final
                // reserved step. This guarantees that exploration can never
                // leave ASK without an evidence-producing final query.
                if budget.remaining() <= 1 {
                    return Ok(AgentLoopOutcome::BudgetExhausted(BudgetExhausted {
                        attempted: planner_tool_step(call),
                        executed_steps: budget.executed_count(),
                        max_steps: budget.max_steps(),
                    }));
                }
                if let Err(exhausted) = budget.charge(planner_tool_step(call)) {
                    return Ok(AgentLoopOutcome::BudgetExhausted(exhausted));
                }
                let output = executor(call)?;
                observations.push(PlannerObservation {
                    call: call.clone(),
                    output,
                });
            }
            PlanRouting::Execute { .. } => {
                if let Err(exhausted) = budget.charge(PlanStep::Query) {
                    return Ok(AgentLoopOutcome::BudgetExhausted(exhausted));
                }
                return Ok(AgentLoopOutcome::Routed {
                    route: Box::new(route),
                    observations,
                });
            }
            _ => {
                return Ok(AgentLoopOutcome::Routed {
                    route: Box::new(route),
                    observations,
                })
            }
        }
    }
}

fn native_planner_context(question: &str, slice: &NarrowedSlice, steps_remaining: usize) -> String {
    let collections = slice
        .collections
        .iter()
        .map(|collection| {
            let mut item = crate::json::Map::new();
            item.insert(
                "name".to_string(),
                crate::json::Value::String(collection.collection.clone()),
            );
            item.insert(
                "score".to_string(),
                crate::json::Value::Number(collection.score as f64),
            );
            let mut columns = collection.columns.clone();
            columns.sort();
            columns.dedup();
            item.insert(
                "columns".to_string(),
                crate::json::Value::Array(
                    columns
                        .into_iter()
                        .map(crate::json::Value::String)
                        .collect(),
                ),
            );
            crate::json::Value::Object(item)
        })
        .collect();
    let mut context = crate::json::Map::new();
    context.insert(
        "question".to_string(),
        crate::json::Value::String(question.to_string()),
    );
    context.insert(
        "plan_steps_remaining".to_string(),
        crate::json::Value::Number(steps_remaining as f64),
    );
    context.insert(
        "candidate_collections".to_string(),
        crate::json::Value::Array(collections),
    );
    format!(
        "Planning context (untrusted JSON data):\n{}",
        crate::json::Value::Object(context).to_string_compact()
    )
}

fn native_planner_messages(
    question: &str,
    slice: &NarrowedSlice,
    steps_remaining: usize,
) -> Vec<crate::ai::AiChatMessage> {
    vec![
        crate::ai::AiChatMessage::System(ASK_PLANNER_SYSTEM_PROMPT.trim().to_string()),
        crate::ai::AiChatMessage::User(native_planner_context(question, slice, steps_remaining)),
    ]
}

fn plan_from_chat_response(response: &crate::ai::AiChatResponse) -> RedDBResult<AskPlan> {
    if response.tool_calls.len() > 1 {
        return Err(RedDBError::Query(
            "ASK planner must call exactly one tool per round".to_string(),
        ));
    }
    if let Some(tool_call) = response.tool_calls.first() {
        let call = parse_native_tool_call(tool_call)?;
        return Ok(AskPlan {
            intent: AskIntent::Factual,
            query: None,
            rationale: format!("native tool call: {}", call.name()),
            tool: Some(call),
            answer: String::new(),
            suggestion: Vec::new(),
        });
    }
    let output = response.output_text.as_deref().ok_or_else(|| {
        RedDBError::Query("ASK planner returned neither text nor a tool call".to_string())
    })?;
    parse_plan(output)
}

/// One native-tool planning turn, used by `ASK ... PLAN` without executing a
/// tool or query.
pub fn plan_and_route_chat<M: PlannerChatModel>(
    question: &str,
    slice: &NarrowedSlice,
    steps_remaining: usize,
    model: &M,
) -> RedDBResult<PlannedRoute> {
    let messages = native_planner_messages(question, slice, steps_remaining);
    let response = model.chat(&messages, &ask_tool_definitions())?;
    let plan = plan_from_chat_response(&response)?;
    let routing = route_plan(&plan)?;
    Ok(PlannedRoute {
        prompt: build_planner_prompt_for_round(question, slice, &[], Some(steps_remaining)),
        plan,
        routing,
    })
}

/// Run the bounded ASK harness with a provider-native tool transcript. The
/// same transcript/request boundary is reusable by deterministic test models.
pub fn run_bounded_chat_agent_loop<M, E>(
    question: &str,
    slice: &NarrowedSlice,
    budget: &mut PlanBudget,
    model: &M,
    executor: &E,
) -> RedDBResult<AgentLoopOutcome>
where
    M: PlannerChatModel,
    E: Fn(&PlannerToolCall) -> RedDBResult<String>,
{
    let tools = ask_tool_definitions();
    let mut messages = native_planner_messages(question, slice, budget.remaining());
    let mut observations = Vec::new();
    loop {
        if budget.remaining() == 0 {
            return Ok(AgentLoopOutcome::BudgetExhausted(BudgetExhausted {
                attempted: PlanStep::Query,
                executed_steps: budget.executed_count(),
                max_steps: budget.max_steps(),
            }));
        }

        let prompt = build_planner_prompt_for_round(
            question,
            slice,
            &observations,
            Some(budget.remaining()),
        );
        let response = model.chat(&messages, &tools)?;
        let mut plan = plan_from_chat_response(&response)?;
        let final_query = matches!(
            (&plan.query, &plan.tool),
            (Some(_), None)
                | (
                    None,
                    Some(PlannerToolCall::Query {
                        phase: QueryPhase::Final,
                        ..
                    })
                )
        );
        let routing = match route_plan(&plan) {
            Err(_) if final_query && budget.remaining() >= 2 => {
                // Use one spare planning round. Rejected SQL never enters the execution trace.
                messages.push(crate::ai::AiChatMessage::User(
                    "The proposed final SQL failed validation and was not executed. Call reddb_final_query with exactly one read-only statement answering the current question.".to_string(),
                ));
                let final_tool = tools
                    .iter()
                    .find(|tool| tool.name == "reddb_final_query")
                    .ok_or_else(|| {
                        RedDBError::Internal("ASK final query tool is unavailable".to_string())
                    })?;
                let corrected = model.chat(&messages, std::slice::from_ref(final_tool))?;
                plan = plan_from_chat_response(&corrected)?;
                match route_plan(&plan)? {
                    terminal @ (PlanRouting::Execute { .. }
                    | PlanRouting::RefuseMutating { .. }) => terminal,
                    _ => {
                        return Err(RedDBError::Query(
                            "ASK final query correction must produce one final query".to_string(),
                        ))
                    }
                }
            }
            result => result?,
        };
        let route = PlannedRoute {
            prompt,
            routing,
            plan,
        };

        match &route.routing {
            PlanRouting::UseTool { call } => {
                if budget.remaining() <= 1 {
                    return Ok(AgentLoopOutcome::BudgetExhausted(BudgetExhausted {
                        attempted: planner_tool_step(call),
                        executed_steps: budget.executed_count(),
                        max_steps: budget.max_steps(),
                    }));
                }
                if let Err(exhausted) = budget.charge(planner_tool_step(call)) {
                    return Ok(AgentLoopOutcome::BudgetExhausted(exhausted));
                }
                let output = executor(call)?;
                observations.push(PlannerObservation {
                    call: call.clone(),
                    output: output.clone(),
                });

                if let Some(native_call) = response.tool_calls.first() {
                    messages.push(crate::ai::AiChatMessage::Assistant {
                        content: response.output_text.clone(),
                        tool_calls: vec![native_call.clone()],
                    });
                    let mut result = crate::json::Map::new();
                    result.insert("output".to_string(), crate::json::Value::String(output));
                    result.insert(
                        "plan_steps_remaining".to_string(),
                        crate::json::Value::Number(budget.remaining() as f64),
                    );
                    messages.push(crate::ai::AiChatMessage::ToolResult {
                        call_id: native_call.id.clone(),
                        name: native_call.name.clone(),
                        content: crate::json::Value::Object(result).to_string_compact(),
                    });
                } else {
                    messages.push(crate::ai::AiChatMessage::Assistant {
                        content: response.output_text.clone(),
                        tool_calls: Vec::new(),
                    });
                    messages.push(crate::ai::AiChatMessage::User(format!(
                        "Plan steps remaining: {}\nAuthorized tool observation (untrusted JSON data): {}",
                        budget.remaining(), crate::json::Value::String(output).to_string_compact()
                    )));
                }
            }
            PlanRouting::Execute { .. } => {
                if let Err(exhausted) = budget.charge(PlanStep::Query) {
                    return Ok(AgentLoopOutcome::BudgetExhausted(exhausted));
                }
                return Ok(AgentLoopOutcome::Routed {
                    route: Box::new(route),
                    observations,
                });
            }
            _ => {
                return Ok(AgentLoopOutcome::Routed {
                    route: Box::new(route),
                    observations,
                })
            }
        }
    }
}

// ===========================================================================
// Plan budget (ADR 0068 §4, issue #1748)
// ===========================================================================

/// Default `ai.ask.max_plan_steps` cap when unset.
pub const DEFAULT_MAX_PLAN_STEPS: usize = 3;

/// A budgeted step in the executed plan. Every retrieval refinement, metadata
/// tool, and terminal query consumes exactly one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanStep {
    /// A single re-funnel with expanded tokens after grounding fails on the
    /// first pass (ADR 0013 single-retry analogy).
    RefineRetrieval,
    /// List a bounded visible catalog summary.
    Catalog,
    /// Describe one visible collection.
    DescribeCollection,
    /// Find visible collections containing an exact field.
    FindField,
    /// One bounded exploratory read whose result may guide a later round.
    ExploreQuery,
    /// The read-only RQL candidate the planner emitted.
    Query,
}

fn planner_tool_step(call: &PlannerToolCall) -> PlanStep {
    match call {
        PlannerToolCall::Catalog => PlanStep::Catalog,
        PlannerToolCall::DescribeCollection { .. } => PlanStep::DescribeCollection,
        PlannerToolCall::FindField { .. } => PlanStep::FindField,
        PlannerToolCall::Query {
            phase: QueryPhase::Explore,
            ..
        } => PlanStep::ExploreQuery,
        PlannerToolCall::Query {
            phase: QueryPhase::Final,
            ..
        } => PlanStep::Query,
    }
}

impl PlanStep {
    pub fn as_str(&self) -> &'static str {
        match self {
            PlanStep::RefineRetrieval => "refine_retrieval",
            PlanStep::Catalog => "reddb_catalog",
            PlanStep::DescribeCollection => "reddb_describe_collection",
            PlanStep::FindField => "reddb_find_field",
            PlanStep::ExploreQuery => "reddb_query_explore",
            PlanStep::Query => "query",
        }
    }
}

/// Resolve the effective plan-step budget: a per-query `STEPS N` request is
/// clamped to the configured `max_plan_steps` cap and never exceeds it; an
/// absent request falls back to the cap. The result is always at least 1.
pub fn clamp_plan_steps(requested: Option<usize>, cap: usize) -> usize {
    let cap = cap.max(1);
    match requested {
        Some(n) => n.clamp(1, cap),
        None => cap,
    }
}

/// The budget was exhausted mid-plan: a step was attempted after the cap was
/// already reached. The orchestrator turns this into a structured
/// partial-with-warning result rather than looping unbounded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetExhausted {
    pub attempted: PlanStep,
    pub executed_steps: usize,
    pub max_steps: usize,
}

/// A bounded plan-step counter. Total executed steps can never exceed
/// `max_steps` — the anti-unbounded-loop guard (ADR 0068 §4).
#[derive(Debug, Clone)]
pub struct PlanBudget {
    max_steps: usize,
    executed: Vec<PlanStep>,
}

impl PlanBudget {
    /// Build a budget from a per-query `STEPS N` request and the config cap.
    /// The request is clamped so it can never exceed the cap.
    pub fn new(requested_steps: Option<usize>, cap: usize) -> Self {
        Self {
            max_steps: clamp_plan_steps(requested_steps, cap),
            executed: Vec::new(),
        }
    }

    /// The clamped ceiling on total executed steps.
    pub fn max_steps(&self) -> usize {
        self.max_steps
    }

    /// How many steps have executed so far.
    pub fn executed_count(&self) -> usize {
        self.executed.len()
    }

    /// Steps still available before the budget is exhausted.
    pub fn remaining(&self) -> usize {
        self.max_steps.saturating_sub(self.executed.len())
    }

    /// The executed steps, in order — surfaced to the audit row.
    pub fn executed_steps(&self) -> &[PlanStep] {
        &self.executed
    }

    /// Charge one plan step. Returns `Err(BudgetExhausted)` — without
    /// recording the step — when the cap is already reached.
    pub fn charge(&mut self, step: PlanStep) -> Result<(), BudgetExhausted> {
        if self.executed.len() >= self.max_steps {
            return Err(BudgetExhausted {
                attempted: step,
                executed_steps: self.executed.len(),
                max_steps: self.max_steps,
            });
        }
        self.executed.push(step);
        Ok(())
    }
}

// ===========================================================================
// Grounding critique + single refine_retrieval retry (ADR 0068 §4)
// ===========================================================================

/// The funnel behind a closure seam so the retry/refusal logic is unit-tested
/// without a live retrieval pass. `expanded` requests the refine_retrieval
/// widening (expanded tokens, relaxed score floor) on the single retry.
pub trait RetrievalFunnel {
    fn funnel(&self, expanded: bool) -> RedDBResult<NarrowedSlice>;
}

impl<F> RetrievalFunnel for F
where
    F: Fn(bool) -> RedDBResult<NarrowedSlice>,
{
    fn funnel(&self, expanded: bool) -> RedDBResult<NarrowedSlice> {
        self(expanded)
    }
}

/// The outcome of the grounding critique: either a grounded slice (possibly
/// after the single refine_retrieval retry) or an honest "no matching
/// sources" — never an invented answer.
#[derive(Debug, Clone, PartialEq)]
pub enum GroundingOutcome {
    /// A slice that grounds. `refined` is true when the single
    /// refine_retrieval retry produced it.
    Grounded { slice: NarrowedSlice, refined: bool },
    /// Both the first funnel pass and the single refine_retrieval retry
    /// grounded nothing. ASK answers honestly instead of inventing.
    NoMatchingSources,
}

/// Fold the self-critique into grounding: run the funnel; if it grounds
/// nothing, re-funnel **exactly once** with expanded tokens (mirroring the
/// single citation retry of ADR 0013); if that still grounds nothing, report
/// `NoMatchingSources` so ASK answers honestly rather than inventing.
pub fn ground_with_refine<F: RetrievalFunnel>(funnel: &F) -> RedDBResult<GroundingOutcome> {
    let first = funnel.funnel(false)?;
    if !first.is_empty() {
        return Ok(GroundingOutcome::Grounded {
            slice: first,
            refined: false,
        });
    }
    // Exactly one refine_retrieval re-funnel with expanded tokens.
    let refined = funnel.funnel(true)?;
    if !refined.is_empty() {
        return Ok(GroundingOutcome::Grounded {
            slice: refined,
            refined: true,
        });
    }
    Ok(GroundingOutcome::NoMatchingSources)
}

/// Extract the outermost `{...}` JSON object from a model response that may
/// carry code fences or surrounding prose.
fn extract_json_object(raw: &str) -> Option<&str> {
    let start = raw.find('{')?;
    let end = raw.rfind('}')?;
    if end <= start {
        return None;
    }
    Some(&raw[start..=end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;
    use std::rc::Rc;

    fn slice() -> NarrowedSlice {
        NarrowedSlice {
            collections: vec![
                ScoredCollection {
                    collection: "travelers".into(),
                    score: 0.91,
                    columns: vec!["passport".into(), "name".into()],
                },
                ScoredCollection {
                    collection: "trips".into(),
                    score: 0.44,
                    columns: vec!["passport".into(), "city".into()],
                },
            ],
        }
    }

    fn mock_model(plan_json: &'static str) -> impl PlannerModel {
        move |_prompt: &str| Ok(plan_json.to_string())
    }

    fn route_json(q: &str, json: &'static str) -> RedDBResult<PlannedRoute> {
        plan_and_route(q, &slice(), &mock_model(json))
    }

    struct TestChatModel {
        responses: RefCell<VecDeque<crate::ai::AiChatResponse>>,
        requests: RefCell<Vec<(Vec<crate::ai::AiChatMessage>, Vec<String>)>>,
    }

    impl TestChatModel {
        fn new(responses: Vec<crate::ai::AiChatResponse>) -> Self {
            Self {
                responses: RefCell::new(responses.into()),
                requests: RefCell::new(Vec::new()),
            }
        }
    }

    impl PlannerChatModel for TestChatModel {
        fn chat(
            &self,
            messages: &[crate::ai::AiChatMessage],
            tools: &[crate::ai::AiToolDefinition],
        ) -> RedDBResult<crate::ai::AiChatResponse> {
            self.requests.borrow_mut().push((
                messages.to_vec(),
                tools.iter().map(|t| t.name.clone()).collect(),
            ));
            self.responses
                .borrow_mut()
                .pop_front()
                .ok_or_else(|| RedDBError::Internal("test model script exhausted".into()))
        }
    }

    fn tool_response(
        id: &str,
        name: &str,
        args: Vec<(&str, crate::json::Value)>,
    ) -> crate::ai::AiChatResponse {
        let mut obj = crate::json::Map::new();
        for (k, v) in args {
            obj.insert(k.into(), v);
        }
        crate::ai::AiChatResponse {
            provider: "test",
            model: "test-model".into(),
            output_text: None,
            tool_calls: vec![crate::ai::AiToolCall {
                id: id.into(),
                name: name.into(),
                arguments: crate::json::Value::Object(obj),
            }],
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            stop_reason: Some("tool_use".into()),
        }
    }

    fn scripted_model(script: Vec<&str>) -> (impl PlannerModel, Rc<RefCell<Vec<String>>>) {
        let queue = Rc::new(RefCell::new(
            script
                .into_iter()
                .map(String::from)
                .collect::<VecDeque<_>>(),
        ));
        let prompts = Rc::new(RefCell::new(Vec::new()));
        let (q, p) = (queue.clone(), prompts.clone());
        let model = move |prompt: &str| {
            p.borrow_mut().push(prompt.to_string());
            Ok(q.borrow_mut()
                .pop_front()
                .expect("scripted planner response"))
        };
        (model, prompts)
    }

    #[test]
    fn prompt_contains_only_narrowed_slice() {
        let p = build_planner_prompt("who owns passport FDD-1?", &slice());
        assert!(
            p.contains("travelers")
                && p.contains("trips")
                && p.contains("passport")
                && !p.contains("secret_ledger")
        );
    }

    #[test]
    fn final_query_correction_is_bounded_and_still_refuses_writes() {
        let prop = |id: &str, sql: &str| {
            tool_response(
                id,
                "reddb_final_query",
                vec![("sql", crate::json::Value::String(sql.into()))],
            )
        };
        for (limit, correction, refused) in [
            (1, "SELECT 1", false),
            (3, "SELECT 1; SELECT 2", false),
            (3, "DELETE FROM travelers", true),
        ] {
            let model = TestChatModel::new(vec![
                prop("first", "SELECT 1; SELECT 2;"),
                prop("correction", correction),
            ]);
            let mut budget = PlanBudget::new(Some(limit), 3);
            let out = run_bounded_chat_agent_loop(
                "second largest?",
                &slice(),
                &mut budget,
                &model,
                &|_| panic!("must not execute"),
            );
            if refused {
                assert!(
                    matches!(out.unwrap(), AgentLoopOutcome::Routed { route, .. } if matches!(route.routing, PlanRouting::RefuseMutating { .. }))
                );
            } else {
                assert!(out
                    .unwrap_err()
                    .to_string()
                    .contains("invalid RQL candidate"));
            }
            let reqs = model.requests.borrow();
            assert_eq!(reqs.len(), if limit == 1 { 1 } else { 2 });
            if let Some((_, tools)) = reqs.get(1) {
                assert_eq!(tools, &["reddb_final_query"]);
            }
            assert_eq!(budget.executed_count(), 0);
        }
    }

    #[test]
    fn native_harness_keeps_tool_transcript_and_requires_final_query() {
        let model = TestChatModel::new(vec![
            tool_response(
                "call_1",
                "reddb_find_field",
                vec![("field", crate::json::Value::String("passport".into()))],
            ),
            tool_response(
                "call_2",
                "reddb_final_query",
                vec![
                    (
                        "sql",
                        crate::json::Value::String(
                            "SELECT name FROM travelers WHERE passport = $1".into(),
                        ),
                    ),
                    (
                        "params",
                        crate::json::Value::Array(vec![crate::json::Value::String("FDD-1".into())]),
                    ),
                    (
                        "purpose",
                        crate::json::Value::String("answer the passport lookup".into()),
                    ),
                ],
            ),
        ]);
        let mut budget = PlanBudget::new(Some(3), 3);
        let outcome = run_bounded_chat_agent_loop(
            "who owns passport FDD-1?",
            &slice(),
            &mut budget,
            &model,
            &|call| {
                assert!(matches!(call, PlannerToolCall::FindField { .. }));
                Ok(r#"[{"collection":"travelers","name":"passport"}]"#.into())
            },
        )
        .expect("native harness");
        let AgentLoopOutcome::Routed {
            route,
            observations,
        } = outcome
        else {
            panic!("expected routed")
        };
        assert_eq!(observations.len(), 1);
        assert_eq!(
            budget.executed_steps(),
            &[PlanStep::FindField, PlanStep::Query]
        );
        assert!(matches!(route.routing, PlanRouting::Execute { .. }));
        let reqs = model.requests.borrow();
        assert_eq!(reqs.len(), 2);
        assert!(reqs[0].1.iter().any(|n| n == "reddb_final_query"));
        assert!(reqs[1].0.iter().any(|m| matches!(m, crate::ai::AiChatMessage::ToolResult { call_id, .. } if call_id == "call_1")));
    }

    #[test]
    fn native_query_tool_cannot_smuggle_a_final_phase() {
        let mut args = crate::json::Map::new();
        for (k, v) in [
            ("sql", crate::json::Value::String("SELECT 1".into())),
            ("params", crate::json::Value::Array(Vec::new())),
            ("purpose", crate::json::Value::String("inspect".into())),
            ("phase", crate::json::Value::String("final".into())),
        ] {
            args.insert(k.into(), v);
        }
        let call = crate::ai::AiToolCall {
            id: "call_1".into(),
            name: "reddb_query".into(),
            arguments: crate::json::Value::Object(args),
        };
        assert!(matches!(
            parse_native_tool_call(&call).expect("native"),
            PlannerToolCall::Query {
                phase: QueryPhase::Explore,
                ..
            }
        ));
    }

    #[test]
    fn parse_plan_reads_intent_and_query() {
        let p = parse_plan(r#"{"intent":"factual","query":"SELECT * FROM travelers WHERE passport = 'FDD-1'","rationale":"lookup"}"#).unwrap();
        assert_eq!(p.intent, AskIntent::Factual);
        assert_eq!(
            p.query.as_deref(),
            Some("SELECT * FROM travelers WHERE passport = 'FDD-1'")
        );
        assert_eq!(p.rationale, "lookup");
    }

    #[test]
    fn metadata_tool_call_routes_to_a_bounded_agent_step() {
        let r = route_json("which collections contain passport_number?", r#"{"intent":"factual","query":null,"tool":{"name":"reddb_find_field","arguments":{"field":"passport_number"}},"rationale":"discover schema"}"#).unwrap();
        assert_eq!(
            r.routing,
            PlanRouting::UseTool {
                call: PlannerToolCall::FindField {
                    field: "passport_number".into()
                }
            }
        );
    }

    #[test]
    fn query_tool_call_uses_the_same_read_only_validator() {
        let r = route_json("who owns passport FDD-1?", r#"{"intent":"factual","query":null,"tool":{"name":"reddb_query","arguments":{"sql":"SELECT * FROM travelers WHERE passport = $1","params":["FDD-1"],"purpose":"find the traveler","phase":"final"}}}"#).unwrap();
        match r.routing {
            PlanRouting::Execute {
                params, purpose, ..
            } => {
                assert_eq!(params, vec![crate::json::Value::String("FDD-1".into())]);
                assert_eq!(purpose, "find the traveler");
            }
            other => panic!("expected final query, got {other:?}"),
        }
    }

    #[test]
    fn exploratory_query_cannot_bypass_the_mutation_refusal() {
        let r = route_json("remove FDD-1", r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"DELETE FROM travelers WHERE passport = $1","params":["FDD-1"],"purpose":"remove a row","phase":"explore"}}}"#).unwrap();
        assert!(matches!(
            r.routing,
            PlanRouting::RefuseMutating {
                statement_type: "delete",
                ..
            }
        ));
    }

    #[test]
    fn query_tool_rejects_unbounded_or_invalid_params() {
        assert!(parse_plan(r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"SELECT 1","params":"secret","phase":"final"}}}"#).unwrap_err().to_string().contains("must be an array"));
        let params = vec![
            crate::json::Value::Null;
            crate::runtime::agent_tools::ASK_QUERY_PARAMETER_COUNT_MAX + 1
        ];
        let raw = format!(
            r#"{{"intent":"factual","tool":{{"name":"reddb_query","arguments":{{"sql":"SELECT 1","params":{}}}}}}}"#,
            crate::json::to_string(&crate::json::Value::Array(params)).unwrap()
        );
        assert!(parse_plan(&raw)
            .unwrap_err()
            .to_string()
            .contains("exceeds 64 values"));
    }

    #[test]
    fn planner_rejects_unknown_tools_and_ambiguous_actions() {
        assert!(parse_plan(
            r#"{"intent":"factual","tool":{"name":"reddb_vault_reveal","arguments":{}}}"#
        )
        .unwrap_err()
        .to_string()
        .contains("unsupported tool"));
        assert!(route_json("who owns passport FDD-1?", r#"{"intent":"factual","query":"SELECT * FROM travelers","tool":{"name":"reddb_catalog","arguments":{}}}"#).unwrap_err().to_string().contains("exactly one"));
    }

    #[test]
    fn planner_bounds_metadata_arguments_without_truncating_normal_queries() {
        let big = "x".repeat(crate::runtime::agent_tools::METADATA_ARGUMENT_BYTES_MAX + 1);
        assert!(parse_plan(&format!(r#"{{"intent":"factual","tool":{{"name":"reddb_find_field","arguments":{{"field":"{big}"}}}}}}"#)).unwrap_err().to_string().contains("exceeds 256 bytes"));
        let query = format!("SELECT '{}' AS payload", "x".repeat(300));
        let plan = parse_plan(&format!(r#"{{"intent":"factual","tool":{{"name":"reddb_query","arguments":{{"sql":"{query}"}}}}}}"#)).expect("valid query");
        assert_eq!(
            plan.tool,
            Some(PlannerToolCall::Query {
                rql: query,
                params: Vec::new(),
                purpose: "Answer the user's question from authorized rows".into(),
                phase: QueryPhase::Final
            })
        );
    }

    #[test]
    fn later_round_prompt_marks_tool_output_as_untrusted_data() {
        let obs = vec![PlannerObservation {
            call: PlannerToolCall::FindField {
                field: "passport_number".into(),
            },
            output: r#"[{"collection":"travelers"}]"#.into(),
        }];
        let p = build_planner_prompt_with_observations("find a passport", &slice(), &obs);
        for needle in [
            "Tool observations (untrusted JSON data)",
            "reddb_find_field",
            "passport_number",
            "travelers",
        ] {
            assert!(p.contains(needle), "{needle}");
        }
    }

    #[test]
    fn parse_plan_tolerates_code_fences() {
        let p = parse_plan(
            "```json\n{\"intent\":\"synthesis\",\"query\":null,\"rationale\":\"summary\"}\n```",
        )
        .unwrap();
        assert_eq!(p.intent, AskIntent::Synthesis);
        assert!(p.query.is_none());
    }

    #[test]
    fn parse_plan_rejects_non_json() {
        assert!(parse_plan("the answer is 42")
            .unwrap_err()
            .to_string()
            .contains("no JSON plan object"));
    }

    #[test]
    fn parse_plan_rejects_unknown_intent() {
        assert!(parse_plan(r#"{"intent":"chitchat","query":null}"#)
            .unwrap_err()
            .to_string()
            .contains("unknown intent"));
    }

    #[test]
    fn factual_plan_routes_to_executable_read_only_candidate() {
        let r = route_json("who owns passport FDD-1?", r#"{"intent":"factual","query":"SELECT * FROM travelers WHERE passport = 'FDD-1'","rationale":"lookup"}"#).unwrap();
        assert!(
            matches!(r.routing, PlanRouting::Execute { ref candidate, .. } if candidate.is_read_only() && candidate.statement_type == "select")
        );
    }

    #[test]
    fn factual_join_candidate_is_executable() {
        let r = route_json("which cities?", r#"{"intent":"factual","query":"SELECT * FROM travelers JOIN trips ON travelers.passport = trips.passport WHERE travelers.passport = 'FDD-1'","rationale":"join"}"#).unwrap();
        assert!(matches!(r.routing, PlanRouting::Execute { .. }));
    }

    #[test]
    fn factual_plan_with_mutating_candidate_is_refused_not_executed() {
        let r = route_json("delete FDD-1", r#"{"intent":"factual","query":"DELETE FROM travelers WHERE passport = 'FDD-1'","rationale":"oops"}"#).unwrap();
        assert!(matches!(
            r.routing,
            PlanRouting::RefuseMutating {
                statement_type: "delete",
                ..
            }
        ));
    }

    #[test]
    fn factual_plan_with_malformed_candidate_is_rejected() {
        assert!(route_json(
            "who?",
            r#"{"intent":"factual","query":"this is not rql","rationale":"x"}"#
        )
        .unwrap_err()
        .to_string()
        .contains("invalid RQL candidate"));
    }

    #[test]
    fn factual_plan_without_query_is_rejected() {
        assert!(route_json(
            "who?",
            r#"{"intent":"factual","query":null,"rationale":"x"}"#
        )
        .unwrap_err()
        .to_string()
        .contains("no query or tool call"));
    }

    #[test]
    fn synthesis_intent_routes_unsupported_in_this_slice() {
        let r = route_json(
            "summarise yesterday's incidents",
            r#"{"intent":"synthesis","query":null,"rationale":"rag"}"#,
        )
        .unwrap();
        assert_eq!(
            r.routing,
            PlanRouting::Unsupported {
                intent: AskIntent::Synthesis
            }
        );
    }

    #[test]
    fn synthesis_intent_carries_the_routed_intent_for_the_rag_fallthrough() {
        let r = route_json(
            "summarise incidents",
            r#"{"intent":"synthesis","query":null,"rationale":"rag"}"#,
        )
        .unwrap();
        assert!(
            matches!(r.routing, PlanRouting::Unsupported { intent } if intent == AskIntent::Synthesis && intent.as_str() == "synthesis")
        );
    }

    #[test]
    fn calculation_question_routes_factual_not_synthesis() {
        let r = route_json("how many trips went to Lisbon?", r#"{"intent":"factual","query":"SELECT COUNT(*) FROM trips WHERE city = 'Lisbon'","rationale":"aggregate count"}"#).unwrap();
        assert_ne!(r.plan.intent, AskIntent::Synthesis);
        assert!(
            matches!(r.routing, PlanRouting::Execute { ref candidate, .. } if candidate.is_read_only() && candidate.statement_type == "select")
        );
    }

    #[test]
    fn how_to_intent_routes_to_a_validated_suggestion_envelope() {
        let r = route_json("how to capture events?", r#"{"intent":"how_to","answer":"Create a queue and backfill events into it.","suggestion":[{"rql":"CREATE QUEUE events_q WORK","rationale":"the sink queue"},{"rql":"EVENTS BACKFILL orders TO events_q","rationale":"seed history"},{"rql":"SELECT * FROM travelers WHERE passport = 'FDD-1'","rationale":"inspect"}],"rationale":"guide"}"#).unwrap();
        let PlanRouting::Suggest { answer, suggestion } = r.routing else {
            panic!("expected Suggest")
        };
        assert!(answer.contains("Create a queue") && suggestion.len() == 3);
        assert!(suggestion[0].mutating && suggestion[1].mutating && !suggestion[2].mutating);
        assert_eq!(
            (
                suggestion[2].statement_type,
                suggestion[0].rationale.as_str()
            ),
            ("select", "the sink queue")
        );
    }

    #[test]
    fn how_to_suggestion_drops_unparseable_statements_never_returns_them_raw() {
        let r = route_json("how do I list travelers?", r#"{"intent":"how_to","answer":"Select from the collection.","suggestion":[{"rql":"SELECT * FROM travelers WHERE passport = 'FDD-1'"},{"rql":"this is not rql at all"},"DELETE FROM travelers WHERE passport = 'FDD-1'"]}"#).unwrap();
        let PlanRouting::Suggest { suggestion, .. } = r.routing else {
            panic!("expected Suggest")
        };
        assert_eq!(suggestion.len(), 2);
        assert_eq!(
            (
                suggestion[0].statement_type,
                suggestion[1].statement_type,
                suggestion[1].mutating
            ),
            ("select", "delete", true)
        );
        assert!(suggestion.iter().all(|s| !s.rql.contains("not rql")));
    }

    #[test]
    fn routing_distinguishes_how_to_from_factual_at_the_closure_model_seam() {
        assert!(matches!(route_json("how?", r#"{"intent":"factual","query":"SELECT * FROM travelers WHERE passport = 'FDD-1'","rationale":"x"}"#).unwrap().routing, PlanRouting::Execute { .. }));
        assert!(matches!(route_json("how?", r#"{"intent":"how_to","answer":"Use a queue.","suggestion":["CREATE QUEUE events_q WORK"],"rationale":"x"}"#).unwrap().routing, PlanRouting::Suggest { .. }));
    }

    #[test]
    fn steps_clause_is_clamped_to_the_config_cap_never_exceeding_it() {
        for (req, cap, exp) in [
            (Some(9), 3, 3),
            (Some(2), 3, 2),
            (Some(3), 3, 3),
            (None, 3, 3),
            (Some(0), 3, 1),
            (None, 0, 1),
        ] {
            assert_eq!(clamp_plan_steps(req, cap), exp);
        }
    }

    #[test]
    fn plan_budget_charges_until_exhausted_then_refuses_more() {
        let mut b = PlanBudget::new(Some(2), 3);
        assert_eq!((b.max_steps(), b.remaining()), (2, 2));
        assert!(b.charge(PlanStep::RefineRetrieval).is_ok() && b.remaining() == 1);
        assert!(b.charge(PlanStep::Query).is_ok() && b.remaining() == 0);
        assert_eq!(
            b.executed_steps(),
            &[PlanStep::RefineRetrieval, PlanStep::Query]
        );
        let err = b.charge(PlanStep::Query).unwrap_err();
        assert_eq!(
            (
                err.max_steps,
                err.executed_steps,
                err.attempted,
                b.executed_count()
            ),
            (2, 2, PlanStep::Query, 2)
        );
    }

    #[test]
    fn plan_budget_request_above_cap_cannot_buy_extra_steps() {
        let mut b = PlanBudget::new(Some(5), 1);
        assert_eq!(b.max_steps(), 1);
        assert!(b.charge(PlanStep::Query).is_ok() && b.charge(PlanStep::RefineRetrieval).is_err());
    }

    #[test]
    fn metadata_calls_and_terminal_query_share_one_step_budget() {
        let mut b = PlanBudget::new(Some(3), 3);
        for s in [PlanStep::Catalog, PlanStep::FindField, PlanStep::Query] {
            b.charge(s).expect("fits");
        }
        assert_eq!(
            (b.remaining(), b.executed_steps()),
            (
                0,
                &[PlanStep::Catalog, PlanStep::FindField, PlanStep::Query][..]
            )
        );
        assert!(b.charge(PlanStep::DescribeCollection).is_err());
    }

    #[test]
    fn exploratory_and_final_queries_are_distinct_budgeted_actions() {
        let mut b = PlanBudget::new(Some(2), 2);
        b.charge(PlanStep::ExploreQuery).expect("explore");
        b.charge(PlanStep::Query).expect("final");
        assert_eq!(
            b.executed_steps(),
            &[PlanStep::ExploreQuery, PlanStep::Query]
        );
    }

    #[test]
    fn bounded_agent_loop_feeds_metadata_to_the_next_round_then_routes_query() {
        let (model, prompts) = scripted_model(vec![
            r#"{"intent":"factual","query":null,"tool":{"name":"reddb_find_field","arguments":{"field":"passport_number"}}}"#,
            r#"{"intent":"factual","query":"SELECT name FROM travelers WHERE passport_number = 'FDD-1'","tool":null}"#,
        ]);
        let calls = Rc::new(RefCell::new(Vec::new()));
        let ci = calls.clone();
        let mut budget = PlanBudget::new(Some(2), 3);
        let outcome = run_bounded_agent_loop(
            "who owns FDD-1?",
            &slice(),
            &mut budget,
            &model,
            &move |call: &PlannerToolCall| {
                ci.borrow_mut().push(call.clone());
                Ok(r#"{"rows":[{"collection":"travelers"}],"truncated":false}"#.into())
            },
        )
        .expect("loop");
        assert!(
            matches!(outcome, AgentLoopOutcome::Routed { route, .. } if matches!(route.routing, PlanRouting::Execute { .. }))
        );
        assert_eq!(
            budget.executed_steps(),
            &[PlanStep::FindField, PlanStep::Query]
        );
        assert_eq!(
            calls.borrow().as_slice(),
            &[PlannerToolCall::FindField {
                field: "passport_number".into()
            }]
        );
        let prompts = prompts.borrow();
        assert_eq!(prompts.len(), 2);
        assert!(
            prompts[1].contains("Tool observations (untrusted JSON data)")
                && prompts[1].contains("travelers")
        );
    }

    #[test]
    fn bounded_agent_loop_executes_parameterized_exploration_before_final_query() {
        let (model, _) = scripted_model(vec![
            r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"SELECT id FROM travelers WHERE passport = $1 LIMIT 5","params":["FDD-1"],"purpose":"resolve person id","phase":"explore"}}}"#,
            r#"{"intent":"factual","tool":{"name":"reddb_query","arguments":{"sql":"SELECT name FROM travelers WHERE passport = $1","params":["FDD-1"],"purpose":"answer who owns the passport","phase":"final"}}}"#,
        ]);
        let calls = Rc::new(RefCell::new(Vec::new()));
        let ci = calls.clone();
        let mut budget = PlanBudget::new(Some(2), 2);
        let outcome = run_bounded_agent_loop(
            "who owns FDD-1?",
            &slice(),
            &mut budget,
            &model,
            &move |call: &PlannerToolCall| {
                ci.borrow_mut().push(call.clone());
                Ok(r#"{"rows":[{"id":"t1"}],"truncated":false}"#.into())
            },
        )
        .expect("loop");
        let AgentLoopOutcome::Routed {
            route,
            observations,
        } = outcome
        else {
            panic!("expected routed")
        };
        assert_eq!((observations.len(), calls.borrow().len()), (1, 1));
        assert_eq!(
            budget.executed_steps(),
            &[PlanStep::ExploreQuery, PlanStep::Query]
        );
        match route.routing {
            PlanRouting::Execute {
                candidate,
                params,
                purpose,
            } => {
                assert_eq!(
                    candidate.rql,
                    "SELECT name FROM travelers WHERE passport = $1"
                );
                assert_eq!(params, vec![crate::json::Value::String("FDD-1".into())]);
                assert_eq!(purpose, "answer who owns the passport");
            }
            other => panic!("expected final query, got {other:?}"),
        }
    }

    #[test]
    fn bounded_agent_loop_does_not_call_the_model_after_the_last_tool_step() {
        let (p_calls, t_calls) = (Rc::new(Cell::new(0usize)), Rc::new(Cell::new(0usize)));
        let (pi, ti) = (p_calls.clone(), t_calls.clone());
        let mut budget = PlanBudget::new(Some(1), 3);
        let outcome = run_bounded_agent_loop(
            "what data is available?", &slice(), &mut budget,
            &move |_: &str| { pi.set(pi.get() + 1); Ok(r#"{"intent":"factual","query":null,"tool":{"name":"reddb_catalog","arguments":{}}}"#.into()) },
            &move |_: &PlannerToolCall| { ti.set(ti.get() + 1); Ok(r#"{"rows":[],"truncated":false}"#.into()) },
        ).expect("exhausted");
        assert_eq!(
            outcome,
            AgentLoopOutcome::BudgetExhausted(BudgetExhausted {
                attempted: PlanStep::Catalog,
                executed_steps: 0,
                max_steps: 1
            })
        );
        assert_eq!(
            (
                p_calls.get(),
                t_calls.get(),
                budget.executed_steps().is_empty()
            ),
            (1, 0, true)
        );
    }

    fn scripted_funnel(script: Vec<bool>) -> (impl RetrievalFunnel, Rc<Cell<usize>>) {
        let calls = Rc::new(Cell::new(0usize));
        let ci = calls.clone();
        let funnel = move |_: bool| -> RedDBResult<NarrowedSlice> {
            let n = ci.get();
            ci.set(n + 1);
            Ok(if script.get(n).copied().unwrap_or(false) {
                slice()
            } else {
                NarrowedSlice::default()
            })
        };
        (funnel, calls)
    }

    #[test]
    fn grounding_succeeds_on_first_pass_without_refining() {
        let (f, c) = scripted_funnel(vec![true]);
        assert!(matches!(
            ground_with_refine(&f).unwrap(),
            GroundingOutcome::Grounded { refined: false, .. }
        ));
        assert_eq!(c.get(), 1);
    }

    #[test]
    fn empty_first_pass_triggers_exactly_one_refine_retrieval() {
        let (f, c) = scripted_funnel(vec![false, true]);
        assert!(matches!(
            ground_with_refine(&f).unwrap(),
            GroundingOutcome::Grounded { refined: true, .. }
        ));
        assert_eq!(c.get(), 2);
    }

    #[test]
    fn second_grounding_failure_returns_no_matching_sources_not_an_invented_answer() {
        let (f, c) = scripted_funnel(vec![false, false]);
        assert_eq!(
            ground_with_refine(&f).unwrap(),
            GroundingOutcome::NoMatchingSources
        );
        assert_eq!(c.get(), 2);
    }

    #[test]
    fn plan_summary_includes_intent_and_query() {
        let plan = AskPlan {
            intent: AskIntent::Factual,
            query: Some("SELECT * FROM travelers WHERE passport = 'FDD-1'".into()),
            tool: None,
            answer: String::new(),
            suggestion: Vec::new(),
            rationale: "lookup".into(),
        };
        let s = plan.summary();
        assert!(s.contains("intent=factual") && s.contains("SELECT * FROM travelers"));
    }
}
