//! `AskResponseEnvelope` — pure serializer for the canonical
//! non-streaming ASK JSON response (issue #406, PRD #391).
//!
//! Deep module: no I/O, no transport, no clock. Owns the on-wire JSON
//! shape that the embedded stdio JSON-RPC `query` method returns, and
//! that gRPC (#407), Postgres-wire (#408), and MCP non-stream (#409)
//! all embed verbatim. Pinning the shape here means a future transport
//! slice cannot accidentally drop `citations`, rename `cache_hit`, or
//! re-shape `validation` without the tests in this file failing first.
//!
//! ## Why a separate module
//!
//! ASK has six new fields the legacy bucketed response did not carry
//! (`answer`, `sources_flat`, `citations`, `validation`, `cache_hit`,
//! `cost_usd`). The acceptance criteria for #406 require every one
//! present in the JSON-RPC response. That's a "field-presence" bug
//! surface — easy to forget one when the wiring slice lands and hard
//! to notice in review. Building the JSON in a tested deep module
//! keeps the wiring slice focused on "where do I write these bytes"
//! and the contract here on "are the bytes right".
//!
//! ## Shape pinned by tests
//!
//! Top-level keys (alphabetised by the `BTreeMap`-backed encoder):
//!
//! - `answer` — full answer text with inline `[^N]` markers.
//! - `cache_hit` — bool.
//! - `citations` — `[{marker, urn}]`, sorted by marker ascending.
//! - `completion_tokens` — number.
//! - `cost_usd` — number.
//! - `exploratory_queries` — bounded SQL queries used during investigation.
//! - `final_query` / `final_query_params` — terminal validation query.
//! - `mode` — `"strict"` or `"lenient"`, the *effective* mode after
//!   provider-capability fallback (#396) — mirrors the audit row #402.
//! - `model` — string.
//! - `prompt_tokens` — number.
//! - `provider` — string.
//! - `reasoning` — bounded planner summary and auditable tool steps; never raw
//!   hidden chain-of-thought.
//! - `retry_count` — number (0 or 1 per #395's one-retry budget).
//! - `sources_flat` — `[{payload, urn}]`, post-RRF (#398) order
//!   preserved verbatim so the client can map `[^N]` → `sources_flat[N-1]`.
//! - `validation` — `{errors, ok, warnings}`. Errors and warnings are
//!   `[{detail, kind}]` to match the shapes audit_record_builder (#402)
//!   and sse_frame_encoder (#405) already pin.
//!
//! Determinism = seed (#400) is *not* in the response. It's recorded
//! in the audit row, not surfaced to the caller — leaking the seed
//! would let a hostile caller replay deterministic answers.

use crate::serde_json::{Map, Value};

/// One row from `sources_flat`. `urn` is the engine entity URN,
/// `payload` is the column-policy-redacted JSON serialised as a
/// string so the envelope JSON stays flat (the client re-parses if
/// it wants structure — matches the SSE `sources` frame shape #405).
#[derive(Debug, Clone, PartialEq)]
pub struct SourceRow {
    pub urn: String,
    pub payload: String,
}

/// One citation: `[^N]` in the answer ↔ `sources_flat[N-1]`.
#[derive(Debug, Clone, PartialEq)]
pub struct Citation {
    pub marker: u32,
    pub urn: String,
}

/// One validation warning. Same shape as the SSE terminal frame so
/// HTTP clients can share parsing code across streaming and non-
/// streaming paths.
#[derive(Debug, Clone, PartialEq)]
pub struct ValidationWarning {
    pub kind: String,
    pub detail: String,
}

/// One validation error. Same shape as warnings; `kind` is one of
/// `"malformed"` / `"out_of_range"` per #395's `ValidationErrorKind`.
#[derive(Debug, Clone, PartialEq)]
pub struct ValidationError {
    pub kind: String,
    pub detail: String,
}

/// Validation block. `ok = false` with non-empty `errors` corresponds
/// to the HTTP 422 path on retry exhaustion (#395).
#[derive(Debug, Clone, PartialEq)]
pub struct Validation {
    pub ok: bool,
    pub warnings: Vec<ValidationWarning>,
    pub errors: Vec<ValidationError>,
}

/// Effective mode actually applied — *after* provider-capability
/// fallback (#396). The originally-requested mode is recorded in the
/// audit row, not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Strict,
    Lenient,
}

impl Mode {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Mode::Strict => "strict",
            Mode::Lenient => "lenient",
        }
    }
}

/// Internal result a non-streaming ASK call produces — input to
/// [`build`]. The wiring slice (deferred) constructs this from
/// `execute_ask`'s outputs.
#[derive(Debug, Clone)]
pub struct AskResult {
    pub answer: String,
    /// Bounded planner trace intended for callers. This is a structured
    /// summary, not hidden model chain-of-thought.
    pub reasoning: Value,
    pub exploratory_queries: Value,
    pub final_query: Option<String>,
    pub final_query_params: Value,
    pub sources_flat: Vec<SourceRow>,
    pub citations: Vec<Citation>,
    pub validation: Validation,
    pub cache_hit: bool,
    pub provider: String,
    pub model: String,
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub cost_usd: f64,
    pub effective_mode: Mode,
    pub retry_count: u32,
}

impl Default for AskResult {
    fn default() -> Self {
        Self {
            answer: String::new(),
            reasoning: Value::Null,
            exploratory_queries: Value::Array(Vec::new()),
            final_query: None,
            final_query_params: Value::Array(Vec::new()),
            sources_flat: Vec::new(),
            citations: Vec::new(),
            validation: Validation {
                ok: true,
                warnings: Vec::new(),
                errors: Vec::new(),
            },
            cache_hit: false,
            provider: String::new(),
            model: String::new(),
            prompt_tokens: 0,
            completion_tokens: 0,
            cost_usd: 0.0,
            effective_mode: Mode::Strict,
            retry_count: 0,
        }
    }
}

/// Serialise an [`AskResult`] to its canonical JSON envelope.
///
/// Output is a `Value::Object` ready to drop into a JSON-RPC `result`
/// field, a gRPC message, or a Postgres-wire single-row result set.
/// Re-running on byte-equal input is byte-equal output (pinned by
/// `build_is_deterministic_across_calls`) — required by the ASK
/// determinism contract (#400).
fn obj<const N: usize>(entries: [(&'static str, Value); N]) -> Value {
    let mut m = Map::new();
    for (k, v) in entries {
        m.insert(k.to_string(), v);
    }
    Value::Object(m)
}

pub fn build(result: &AskResult) -> Value {
    obj([
        ("answer", Value::String(result.answer.clone())),
        ("cache_hit", Value::Bool(result.cache_hit)),
        ("citations", citations_value(&result.citations)),
        (
            "completion_tokens",
            Value::Number(result.completion_tokens as f64),
        ),
        ("cost_usd", Value::Number(result.cost_usd)),
        ("exploratory_queries", result.exploratory_queries.clone()),
        (
            "final_query",
            result
                .final_query
                .as_ref()
                .map_or(Value::Null, |q| Value::String(q.clone())),
        ),
        ("final_query_params", result.final_query_params.clone()),
        ("mode", Value::String(result.effective_mode.as_str().into())),
        ("model", Value::String(result.model.clone())),
        ("prompt_tokens", Value::Number(result.prompt_tokens as f64)),
        ("provider", Value::String(result.provider.clone())),
        ("reasoning", result.reasoning.clone()),
        ("retry_count", Value::Number(result.retry_count as f64)),
        ("sources_flat", sources_value(&result.sources_flat)),
        ("validation", validation_value(&result.validation)),
    ])
}

pub(super) fn citations_value(cites: &[Citation]) -> Value {
    let mut sorted: Vec<Citation> = cites.to_vec();
    sorted.sort_by_key(|c| c.marker);
    Value::Array(
        sorted
            .into_iter()
            .map(|c| {
                obj([
                    ("marker", Value::Number(c.marker as f64)),
                    ("urn", Value::String(c.urn)),
                ])
            })
            .collect(),
    )
}

pub(super) fn sources_value(rows: &[SourceRow]) -> Value {
    Value::Array(
        rows.iter()
            .map(|r| {
                obj([
                    ("payload", Value::String(r.payload.clone())),
                    ("urn", Value::String(r.urn.clone())),
                ])
            })
            .collect(),
    )
}

fn kind_detail(kind: &str, detail: &str) -> Value {
    obj([
        ("detail", Value::String(detail.to_string())),
        ("kind", Value::String(kind.to_string())),
    ])
}

pub(super) fn validation_value(v: &Validation) -> Value {
    obj([
        (
            "errors",
            Value::Array(
                v.errors
                    .iter()
                    .map(|e| kind_detail(&e.kind, &e.detail))
                    .collect(),
            ),
        ),
        ("ok", Value::Bool(v.ok)),
        (
            "warnings",
            Value::Array(
                v.warnings
                    .iter()
                    .map(|w| kind_detail(&w.kind, &w.detail))
                    .collect(),
            ),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> AskResult {
        AskResult {
            answer: "X is 42 [^1].".into(),
            reasoning: Value::Null,
            exploratory_queries: Value::Array(Vec::new()),
            final_query: None,
            final_query_params: Value::Array(Vec::new()),
            sources_flat: vec![SourceRow {
                urn: "urn:reddb:row:1".into(),
                payload: "{\"k\":\"v\"}".into(),
            }],
            citations: vec![Citation {
                marker: 1,
                urn: "urn:reddb:row:1".into(),
            }],
            validation: Validation {
                ok: true,
                warnings: vec![],
                errors: vec![],
            },
            cache_hit: false,
            provider: "openai".into(),
            model: "gpt-4o-mini".into(),
            prompt_tokens: 123,
            completion_tokens: 45,
            cost_usd: 0.000_321,
            effective_mode: Mode::Strict,
            retry_count: 0,
        }
    }

    fn build_with(f: impl FnOnce(&mut AskResult)) -> Value {
        let mut r = fixture();
        f(&mut r);
        build(&r)
    }

    #[test]
    fn build_emits_every_required_key() {
        let v = build(&fixture());
        let mut keys: Vec<_> = v.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort();
        assert_eq!(
            keys,
            vec![
                "answer",
                "cache_hit",
                "citations",
                "completion_tokens",
                "cost_usd",
                "exploratory_queries",
                "final_query",
                "final_query_params",
                "mode",
                "model",
                "prompt_tokens",
                "provider",
                "reasoning",
                "retry_count",
                "sources_flat",
                "validation",
            ]
        );
    }

    #[test]
    fn answer_text_preserved_with_inline_markers() {
        assert_eq!(
            build(&fixture()).get("answer").and_then(Value::as_str),
            Some("X is 42 [^1].")
        );
    }

    #[test]
    fn planner_trace_is_preserved_without_reformatting() {
        let v = build_with(|r| {
            r.reasoning = Value::Object(
                [("summary".into(), Value::String("Checked events".into()))]
                    .into_iter()
                    .collect(),
            );
            r.exploratory_queries = Value::Array(vec![Value::Object(
                [(
                    "sql".into(),
                    Value::String("SELECT id FROM events LIMIT 1".into()),
                )]
                .into_iter()
                .collect(),
            )]);
            r.final_query = Some("SELECT id FROM events ORDER BY id DESC LIMIT 1".into());
            r.final_query_params = Value::Array(vec![Value::Integer(7)]);
        });
        assert_eq!(
            v.get("reasoning")
                .and_then(|x| x.get("summary"))
                .and_then(Value::as_str),
            Some("Checked events")
        );
        assert_eq!(
            v.get("final_query").and_then(Value::as_str),
            Some("SELECT id FROM events ORDER BY id DESC LIMIT 1")
        );
    }

    #[test]
    fn cache_hit_serializes_as_bool() {
        assert_eq!(
            build_with(|r| r.cache_hit = true)
                .get("cache_hit")
                .and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn citations_are_sorted_by_marker_ascending() {
        let v = build_with(|r| {
            r.citations = [(3, "urn:c"), (1, "urn:a"), (2, "urn:b")]
                .into_iter()
                .map(|(marker, u)| Citation {
                    marker,
                    urn: u.into(),
                })
                .collect()
        });
        let markers: Vec<_> = v
            .get("citations")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .map(|c| c.get("marker").and_then(Value::as_u64).unwrap())
            .collect();
        assert_eq!(markers, vec![1, 2, 3]);
    }

    #[test]
    fn sources_flat_preserves_input_order() {
        let v = build_with(|r| {
            r.sources_flat = ["urn:z", "urn:a"]
                .into_iter()
                .map(|u| SourceRow {
                    urn: u.into(),
                    payload: "{}".into(),
                })
                .collect()
        });
        let arr = v.get("sources_flat").and_then(Value::as_array).unwrap();
        assert_eq!(
            (
                arr[0].get("urn").and_then(Value::as_str),
                arr[1].get("urn").and_then(Value::as_str)
            ),
            (Some("urn:z"), Some("urn:a"))
        );
    }

    #[test]
    fn sources_row_carries_payload_as_string() {
        let v = build(&fixture());
        assert_eq!(
            v.get("sources_flat").and_then(Value::as_array).unwrap()[0]
                .get("payload")
                .and_then(Value::as_str),
            Some("{\"k\":\"v\"}")
        );
    }

    #[test]
    fn validation_ok_carries_empty_arrays() {
        let v = build(&fixture());
        let val = v.get("validation").unwrap();
        assert_eq!(val.get("ok").and_then(Value::as_bool), Some(true));
        assert_eq!(
            (
                val.get("warnings").and_then(Value::as_array).unwrap().len(),
                val.get("errors").and_then(Value::as_array).unwrap().len()
            ),
            (0, 0)
        );
    }

    #[test]
    fn validation_carries_warnings_and_errors_with_kind_detail() {
        let v = build_with(|r| {
            r.validation = Validation {
                ok: false,
                warnings: vec![ValidationWarning {
                    kind: "mode_fallback".into(),
                    detail: "ollama".into(),
                }],
                errors: vec![ValidationError {
                    kind: "out_of_range".into(),
                    detail: "marker 7 > 3 sources".into(),
                }],
            }
        });
        let val = v.get("validation").unwrap();
        assert_eq!(val.get("ok").and_then(Value::as_bool), Some(false));
        let (w, e) = (
            val.get("warnings").and_then(Value::as_array).unwrap(),
            val.get("errors").and_then(Value::as_array).unwrap(),
        );
        assert_eq!(
            (
                w[0].get("kind").and_then(Value::as_str),
                w[0].get("detail").and_then(Value::as_str),
                e[0].get("kind").and_then(Value::as_str)
            ),
            (Some("mode_fallback"), Some("ollama"), Some("out_of_range"))
        );
    }

    #[test]
    fn mode_serializes_as_strict_or_lenient() {
        assert_eq!(
            build_with(|r| r.effective_mode = Mode::Strict)
                .get("mode")
                .and_then(Value::as_str),
            Some("strict")
        );
        assert_eq!(
            build_with(|r| r.effective_mode = Mode::Lenient)
                .get("mode")
                .and_then(Value::as_str),
            Some("lenient")
        );
    }

    #[test]
    fn usage_fields_flat_at_top_level() {
        let v = build(&fixture());
        assert_eq!(
            (
                v.get("prompt_tokens").and_then(Value::as_u64),
                v.get("completion_tokens").and_then(Value::as_u64),
                v.get("cost_usd").is_some()
            ),
            (Some(123), Some(45), true)
        );
    }

    #[test]
    fn cost_usd_keeps_fractional_precision() {
        assert_eq!(
            build_with(|r| r.cost_usd = 0.000_321)
                .get("cost_usd")
                .and_then(Value::as_f64),
            Some(0.000_321)
        );
    }

    #[test]
    fn retry_count_zero_and_one_both_round_trip() {
        for n in [0u32, 1] {
            assert_eq!(
                build_with(|r| r.retry_count = n)
                    .get("retry_count")
                    .and_then(Value::as_u64),
                Some(n as u64)
            );
        }
    }

    #[test]
    fn does_not_expose_seed_or_temperature() {
        let v = build(&fixture());
        let obj = v.as_object().unwrap();
        assert!(!obj.contains_key("seed") && !obj.contains_key("temperature"));
    }

    #[test]
    fn empty_sources_and_citations_are_arrays_not_null() {
        let v = build_with(|r| {
            r.sources_flat.clear();
            r.citations.clear();
        });
        assert!(v
            .get("sources_flat")
            .and_then(Value::as_array)
            .unwrap()
            .is_empty());
        assert!(v
            .get("citations")
            .and_then(Value::as_array)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn answer_escaping_handled_by_compact_encoder() {
        let bytes =
            build_with(|r| r.answer = "she said \"hi\"\nnewline".into()).to_string_compact();
        assert!(bytes.contains(r#"\"hi\""#) && bytes.contains(r#"\n"#));
    }

    #[test]
    fn build_is_deterministic_across_calls() {
        let r = fixture();
        assert_eq!(build(&r).to_string_compact(), build(&r).to_string_compact());
    }

    #[test]
    fn build_is_deterministic_across_clone_inputs() {
        let r1 = fixture();
        assert_eq!(
            build(&r1).to_string_compact(),
            build(&r1.clone()).to_string_compact()
        );
    }

    #[test]
    fn top_level_key_order_is_alphabetical() {
        let bytes = build(&fixture()).to_string_compact();
        let pos: Vec<_> = [
            "\"answer\"",
            "\"cache_hit\"",
            "\"citations\"",
            "\"validation\"",
        ]
        .into_iter()
        .map(|k| bytes.find(k).unwrap())
        .collect();
        assert!(pos.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn citation_with_same_marker_is_stable_under_sort() {
        let v = build_with(|r| {
            r.citations = ["urn:first", "urn:second"]
                .into_iter()
                .map(|u| Citation {
                    marker: 1,
                    urn: u.into(),
                })
                .collect()
        });
        let arr = v.get("citations").and_then(Value::as_array).unwrap();
        assert_eq!(
            (
                arr[0].get("urn").and_then(Value::as_str),
                arr[1].get("urn").and_then(Value::as_str)
            ),
            (Some("urn:first"), Some("urn:second"))
        );
    }
}
