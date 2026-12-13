//! `GrpcAskMessage` — pure builder pinning the typed gRPC `AskReply`
//! shape (issue #407, PRD #391).
//!
//! Deep module: no I/O, no transport, no codegen dependency. Defines
//! the typed gRPC message shape and a pure converter from the
//! canonical [`super::ask_response_envelope::AskResult`] to the typed
//! reply. The proto edit + service-impl wiring slice is deferred —
//! pinning the shape here means the wiring slice cannot quietly drop
//! `citations`, reorder field tags, or re-shape `validation` without
//! the tests in this file failing first.
//!
//! ## Why a separate module
//!
//! The current gRPC `Ask` RPC (`service_impl.rs::ask`) returns a
//! generic `PayloadReply { payload_json }` — the legacy bucketed-only
//! shape. PRD #391's AC for #407 requires the full ASK schema as a
//! typed gRPC message so existing gRPC clients (Go's `pgx`-style
//! drivers, JVM `io.grpc.*`, dotnet `Grpc.Net.Client`) get field-typed
//! deserialisation rather than a JSON blob to parse twice.
//!
//! Two things must stay aligned across the slice:
//!
//! 1. The proto field numbers are an external API — once a tag is
//!    shipped, it cannot change without breaking compiled clients.
//!    Pinned by [`PROTO_TAGS`] + tests.
//! 2. Field set must match [`super::ask_response_envelope`] one-to-one
//!    so the JSON envelope (used by JSON-RPC #406, MCP non-stream
//!    #409, PG-wire #408) and the gRPC reply describe the same data.
//!    Pinned by `field_set_matches_json_envelope`.
//!
//! ## Field tags (proto3)
//!
//! `AskReply` (top-level):
//! - 1 `string answer`
//! - 2 `string sources_flat_json`   (JSON-encoded array, same bytes as the envelope's `sources_flat`)
//! - 3 `repeated Citation citations`
//! - 4 `Validation validation`
//! - 5 `string provider`
//! - 6 `string model`
//! - 7 `uint32 prompt_tokens`
//! - 8 `uint32 completion_tokens`
//! - 9 `double cost_usd`
//! - 10 `bool cache_hit`
//! - 11 `string mode`               ("strict" | "lenient" — effective)
//! - 12 `uint32 retry_count`
//! - 13 `string reasoning_json`
//! - 14 `string exploratory_queries_json`
//! - 15 `optional string final_query`
//! - 16 `string final_query_params_json`
//!
//! `Citation`:
//! - 1 `uint32 marker`
//! - 2 `string urn`
//!
//! `Validation`:
//! - 1 `bool ok`
//! - 2 `repeated ValidationItem warnings`
//! - 3 `repeated ValidationItem errors`
//!
//! `ValidationItem`:
//! - 1 `string kind`     ("malformed" | "out_of_range")
//! - 2 `string detail`
//!
//! `sources_flat` is carried as a single JSON string (`sources_flat_json`)
//! rather than a `repeated SourceRow` to keep parity with the envelope
//! shape and avoid forcing per-row payload re-encoding. Clients that
//! want structured rows parse the JSON; the same bytes already flow on
//! JSON-RPC #406, MCP #409, and PG-wire #408.
//!
//! Determinism = seed (#400) is *not* in the reply. Mirrors the JSON
//! envelope's omission — see `ask_response_envelope` rationale.

use super::ask_response_envelope::{
    AskResult, Citation as EnvCitation, Mode, SourceRow, Validation as EnvValidation,
    ValidationError, ValidationWarning,
};

/// One citation row in the typed gRPC reply.
#[derive(Debug, Clone, PartialEq)]
pub struct GrpcCitation {
    pub marker: u32,
    pub urn: String,
}

/// One validation item (warning or error).
#[derive(Debug, Clone, PartialEq)]
pub struct GrpcValidationItem {
    pub kind: String,
    pub detail: String,
}

/// Validation block.
#[derive(Debug, Clone, PartialEq)]
pub struct GrpcValidation {
    pub ok: bool,
    pub warnings: Vec<GrpcValidationItem>,
    pub errors: Vec<GrpcValidationItem>,
}

/// Typed gRPC `AskReply` body.
#[derive(Debug, Clone, PartialEq)]
pub struct GrpcAskReply {
    pub answer: String,
    pub sources_flat_json: String,
    pub citations: Vec<GrpcCitation>,
    pub validation: GrpcValidation,
    pub provider: String,
    pub model: String,
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub cost_usd: f64,
    pub cache_hit: bool,
    pub mode: String,
    pub retry_count: u32,
    pub reasoning_json: String,
    pub exploratory_queries_json: String,
    pub final_query: Option<String>,
    pub final_query_params_json: String,
}

/// Proto field tags for `AskReply` — pinned constants. Editing any of
/// these is a wire-breaking change and the tests in this module will
/// catch it.
pub mod proto_tags {
    pub mod ask_reply {
        pub const ANSWER: u32 = 1;
        pub const SOURCES_FLAT_JSON: u32 = 2;
        pub const CITATIONS: u32 = 3;
        pub const VALIDATION: u32 = 4;
        pub const PROVIDER: u32 = 5;
        pub const MODEL: u32 = 6;
        pub const PROMPT_TOKENS: u32 = 7;
        pub const COMPLETION_TOKENS: u32 = 8;
        pub const COST_USD: u32 = 9;
        pub const CACHE_HIT: u32 = 10;
        pub const MODE: u32 = 11;
        pub const RETRY_COUNT: u32 = 12;
        pub const REASONING_JSON: u32 = 13;
        pub const EXPLORATORY_QUERIES_JSON: u32 = 14;
        pub const FINAL_QUERY: u32 = 15;
        pub const FINAL_QUERY_PARAMS_JSON: u32 = 16;
    }
    pub mod citation {
        pub const MARKER: u32 = 1;
        pub const URN: u32 = 2;
    }
    pub mod validation {
        pub const OK: u32 = 1;
        pub const WARNINGS: u32 = 2;
        pub const ERRORS: u32 = 3;
    }
    pub mod validation_item {
        pub const KIND: u32 = 1;
        pub const DETAIL: u32 = 2;
    }
}

/// Build the typed gRPC reply from the canonical `AskResult`.
///
/// Citation ordering, `sources_flat` ordering, and field semantics
/// match [`super::ask_response_envelope::build`] one-to-one. Running
/// this on byte-equal input is byte-equal output (pinned by
/// `build_is_deterministic_across_calls`) — required by the ASK
/// determinism contract (#400).
pub fn build(result: &AskResult) -> GrpcAskReply {
    let mut citations: Vec<GrpcCitation> = result
        .citations
        .iter()
        .map(|c: &EnvCitation| GrpcCitation {
            marker: c.marker,
            urn: c.urn.clone(),
        })
        .collect();
    citations.sort_by_key(|c| c.marker);

    GrpcAskReply {
        answer: result.answer.clone(),
        sources_flat_json: sources_flat_json(&result.sources_flat),
        citations,
        validation: validation_from(&result.validation),
        provider: result.provider.clone(),
        model: result.model.clone(),
        prompt_tokens: result.prompt_tokens,
        completion_tokens: result.completion_tokens,
        cost_usd: result.cost_usd,
        cache_hit: result.cache_hit,
        mode: mode_str(result.effective_mode).to_string(),
        retry_count: result.retry_count,
        reasoning_json: result.reasoning.to_string_compact(),
        exploratory_queries_json: result.exploratory_queries.to_string_compact(),
        final_query: result.final_query.clone(),
        final_query_params_json: result.final_query_params.to_string_compact(),
    }
}

fn mode_str(mode: Mode) -> &'static str {
    match mode {
        Mode::Strict => "strict",
        Mode::Lenient => "lenient",
    }
}

fn validation_from(v: &EnvValidation) -> GrpcValidation {
    GrpcValidation {
        ok: v.ok,
        warnings: v.warnings.iter().map(warning_item).collect(),
        errors: v.errors.iter().map(error_item).collect(),
    }
}

fn warning_item(w: &ValidationWarning) -> GrpcValidationItem {
    GrpcValidationItem {
        kind: w.kind.clone(),
        detail: w.detail.clone(),
    }
}

fn error_item(e: &ValidationError) -> GrpcValidationItem {
    GrpcValidationItem {
        kind: e.kind.clone(),
        detail: e.detail.clone(),
    }
}

fn sources_flat_json(rows: &[SourceRow]) -> String {
    // Order preserved verbatim — post-RRF rank is the contract since
    // citation `[^N]` indexes into the array, and reordering would
    // silently break grounding. Keys alphabetised (`payload`, `urn`)
    // to match the envelope's `BTreeMap`-backed encoder.
    let mut out = String::from("[");
    for (i, r) in rows.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('{');
        out.push_str("\"payload\":");
        push_json_string(&mut out, &r.payload);
        out.push(',');
        out.push_str("\"urn\":");
        push_json_string(&mut out, &r.urn);
        out.push('}');
    }
    out.push(']');
    out
}

fn push_json_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::proto_tags::*;
    use super::*;
    use crate::runtime::ai::ask_response_envelope::{
        AskResult, Citation as EnvCitation, Mode, SourceRow, Validation as EnvValidation,
        ValidationError, ValidationWarning,
    };

    fn sample_result() -> AskResult {
        AskResult {
            answer: "The capital is Lisbon [^1].".into(),
            reasoning: crate::json::Value::Null,
            exploratory_queries: crate::json::Value::Array(Vec::new()),
            final_query: None,
            final_query_params: crate::json::Value::Array(Vec::new()),
            sources_flat: vec![SourceRow {
                urn: "urn:reddb:row:cities/42".into(),
                payload: "{\"name\":\"Lisbon\"}".into(),
            }],
            citations: vec![EnvCitation {
                marker: 1,
                urn: "urn:reddb:row:cities/42".into(),
            }],
            validation: EnvValidation {
                ok: true,
                warnings: vec![],
                errors: vec![],
            },
            cache_hit: false,
            provider: "openai".into(),
            model: "gpt-4o-mini".into(),
            prompt_tokens: 123,
            completion_tokens: 17,
            cost_usd: 0.0042,
            effective_mode: Mode::Strict,
            retry_count: 0,
        }
    }

    fn build_with(f: impl FnOnce(&mut AskResult)) -> GrpcAskReply {
        let mut r = sample_result();
        f(&mut r);
        build(&r)
    }

    #[test]
    fn build_emits_every_top_level_field() {
        let (r, reply) = (sample_result(), build(&sample_result()));
        assert_eq!(
            (
                &reply.answer,
                &reply.provider,
                &reply.model,
                reply.prompt_tokens,
                reply.completion_tokens,
                reply.cost_usd,
                reply.cache_hit,
                reply.retry_count
            ),
            (
                &r.answer,
                &r.provider,
                &r.model,
                r.prompt_tokens,
                r.completion_tokens,
                r.cost_usd,
                r.cache_hit,
                r.retry_count
            )
        );
        assert_eq!(
            (
                reply.mode.as_str(),
                reply.reasoning_json.as_str(),
                reply.exploratory_queries_json.as_str(),
                reply.final_query.as_deref(),
                reply.final_query_params_json.as_str()
            ),
            ("strict", "null", "[]", None, "[]")
        );
        assert!(
            reply.validation.ok && reply.citations.len() == 1 && reply.citations[0].marker == 1
        );
        assert!(reply.sources_flat_json.starts_with('[') && reply.sources_flat_json.ends_with(']'));
    }

    #[test]
    fn mode_strict_serialises_as_strict() {
        assert_eq!(
            build_with(|r| r.effective_mode = Mode::Strict).mode,
            "strict"
        );
    }

    #[test]
    fn mode_lenient_serialises_as_lenient() {
        assert_eq!(
            build_with(|r| r.effective_mode = Mode::Lenient).mode,
            "lenient"
        );
    }

    #[test]
    fn citations_sorted_by_marker_ascending() {
        let reply = build_with(|r| {
            r.citations = [(3, "urn:c"), (1, "urn:a"), (2, "urn:b")]
                .into_iter()
                .map(|(marker, u)| EnvCitation {
                    marker,
                    urn: u.into(),
                })
                .collect()
        });
        assert_eq!(
            reply.citations.iter().map(|c| c.marker).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn citation_same_marker_is_stable() {
        let reply = build_with(|r| {
            r.citations = ["urn:first", "urn:second"]
                .into_iter()
                .map(|u| EnvCitation {
                    marker: 1,
                    urn: u.into(),
                })
                .collect()
        });
        assert_eq!(
            (
                reply.citations[0].urn.as_str(),
                reply.citations[1].urn.as_str()
            ),
            ("urn:first", "urn:second")
        );
    }

    #[test]
    fn sources_flat_preserves_order_verbatim() {
        let reply = build_with(|r| {
            r.sources_flat = ["urn:b", "urn:a"]
                .into_iter()
                .map(|u| SourceRow {
                    urn: u.into(),
                    payload: "{}".into(),
                })
                .collect()
        });
        assert!(
            reply.sources_flat_json.find("urn:b").unwrap()
                < reply.sources_flat_json.find("urn:a").unwrap()
        );
    }

    #[test]
    fn empty_sources_serialises_as_empty_array() {
        assert_eq!(
            build_with(|r| r.sources_flat.clear()).sources_flat_json,
            "[]"
        );
    }

    #[test]
    fn empty_citations_yields_empty_vec_not_panic() {
        assert!(build_with(|r| r.citations.clear()).citations.is_empty());
    }

    #[test]
    fn sources_flat_json_keys_alphabetised() {
        let json = build_with(|r| {
            r.sources_flat = vec![SourceRow {
                urn: "urn:x".into(),
                payload: "p".into(),
            }]
        })
        .sources_flat_json;
        assert!(json.find("\"payload\"").unwrap() < json.find("\"urn\"").unwrap());
    }

    #[test]
    fn sources_flat_json_escapes_quotes_and_backslashes() {
        let json = build_with(|r| {
            r.sources_flat = vec![SourceRow {
                urn: "urn:row".into(),
                payload: "{\"k\":\"v\\\"\"}".into(),
            }]
        })
        .sources_flat_json;
        let parsed: crate::serde_json::Value = crate::serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.as_array().unwrap().len(), 1);
    }

    #[test]
    fn sources_flat_json_escapes_control_chars() {
        let json = build_with(|r| {
            r.sources_flat = vec![SourceRow {
                urn: "urn:row".into(),
                payload: "line1\nline2\ttab\u{0001}ctrl".into(),
            }]
        })
        .sources_flat_json;
        let parsed: crate::serde_json::Value = crate::serde_json::from_str(&json).unwrap();
        let payload = parsed.as_array().unwrap()[0]["payload"].as_str().unwrap();
        assert!(payload.contains('\n') && payload.contains('\t') && payload.contains('\u{0001}'));
    }

    #[test]
    fn validation_warnings_and_errors_roundtrip() {
        let reply = build_with(|r| {
            r.validation = EnvValidation {
                ok: false,
                warnings: vec![ValidationWarning {
                    kind: "malformed".into(),
                    detail: "missing marker".into(),
                }],
                errors: vec![ValidationError {
                    kind: "out_of_range".into(),
                    detail: "marker > sources".into(),
                }],
            }
        });
        assert!(
            !reply.validation.ok
                && reply.validation.warnings.len() == 1
                && reply.validation.errors.len() == 1
        );
        assert_eq!(
            (
                reply.validation.warnings[0].kind.as_str(),
                reply.validation.warnings[0].detail.as_str(),
                reply.validation.errors[0].kind.as_str()
            ),
            ("malformed", "missing marker", "out_of_range")
        );
    }

    #[test]
    fn cache_hit_records_zero_cost_and_tokens_when_zero() {
        let reply = build_with(|r| {
            r.cache_hit = true;
            r.prompt_tokens = 0;
            r.completion_tokens = 0;
            r.cost_usd = 0.0;
        });
        assert_eq!(
            (
                reply.cache_hit,
                reply.prompt_tokens,
                reply.completion_tokens,
                reply.cost_usd
            ),
            (true, 0, 0, 0.0)
        );
    }

    #[test]
    fn build_is_deterministic_across_calls() {
        let r = sample_result();
        assert_eq!(build(&r), build(&r));
    }

    #[test]
    fn does_not_expose_seed_or_temperature() {
        let GrpcAskReply {
            answer: _,
            sources_flat_json: _,
            citations: _,
            validation: _,
            provider: _,
            model: _,
            prompt_tokens: _,
            completion_tokens: _,
            cost_usd: _,
            cache_hit: _,
            mode: _,
            retry_count: _,
            reasoning_json: _,
            exploratory_queries_json: _,
            final_query: _,
            final_query_params_json: _,
        } = build(&sample_result());
    }

    #[test]
    fn ask_reply_proto_tags_pinned() {
        assert_eq!(
            [
                ask_reply::ANSWER,
                ask_reply::SOURCES_FLAT_JSON,
                ask_reply::CITATIONS,
                ask_reply::VALIDATION,
                ask_reply::PROVIDER,
                ask_reply::MODEL,
                ask_reply::PROMPT_TOKENS,
                ask_reply::COMPLETION_TOKENS,
                ask_reply::COST_USD,
                ask_reply::CACHE_HIT,
                ask_reply::MODE,
                ask_reply::RETRY_COUNT,
                ask_reply::REASONING_JSON,
                ask_reply::EXPLORATORY_QUERIES_JSON,
                ask_reply::FINAL_QUERY,
                ask_reply::FINAL_QUERY_PARAMS_JSON,
            ],
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
        );
    }

    #[test]
    fn ask_reply_proto_tags_are_unique_and_contiguous() {
        let tags = [
            ask_reply::ANSWER,
            ask_reply::SOURCES_FLAT_JSON,
            ask_reply::CITATIONS,
            ask_reply::VALIDATION,
            ask_reply::PROVIDER,
            ask_reply::MODEL,
            ask_reply::PROMPT_TOKENS,
            ask_reply::COMPLETION_TOKENS,
            ask_reply::COST_USD,
            ask_reply::CACHE_HIT,
            ask_reply::MODE,
            ask_reply::RETRY_COUNT,
            ask_reply::REASONING_JSON,
            ask_reply::EXPLORATORY_QUERIES_JSON,
            ask_reply::FINAL_QUERY,
            ask_reply::FINAL_QUERY_PARAMS_JSON,
        ];
        let mut sorted = tags.to_vec();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), tags.len());
        assert_eq!(sorted, (1u32..=tags.len() as u32).collect::<Vec<_>>());
    }

    #[test]
    fn nested_message_proto_tags_pinned() {
        assert_eq!(
            (
                citation::MARKER,
                citation::URN,
                validation::OK,
                validation::WARNINGS,
                validation::ERRORS,
                validation_item::KIND,
                validation_item::DETAIL
            ),
            (1, 2, 1, 2, 3, 1, 2)
        );
    }

    #[test]
    fn field_set_matches_json_envelope() {
        let envelope = crate::runtime::ai::ask_response_envelope::build(&sample_result());
        let keys: Vec<_> = envelope
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let expected = [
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
        ];
        for k in &expected {
            assert!(keys.contains(k), "envelope missing key {k}");
        }
        assert_eq!(keys.len(), expected.len());
    }
}
