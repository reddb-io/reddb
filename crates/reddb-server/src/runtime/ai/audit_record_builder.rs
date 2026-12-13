//! `AuditRecordBuilder` — pure builder for `red.ask.audit` rows.
//!
//! Issue #402 (PRD #391): every ASK call writes one row to the
//! `red.ask.audit` system collection. This module owns the *shape* of
//! that row: which fields exist, how `answer_hash` is computed, what
//! `include_answer` toggles, what the keys look like on the wire.
//!
//! Deep module: no I/O, no clock, no collection access. Inputs are
//! plain data (the call state assembled by `execute_ask`); the output
//! is a [`BTreeMap`] ready to be passed to the insert path. Keeping
//! the builder pure means the audit schema is pinned by unit tests
//! and can't drift behind the spec.
//!
//! ## Field policy
//!
//! Always present (PRD §audit, ADR-319 `red_*` convention):
//!
//! - `ts` — caller-injected wall time in epoch nanoseconds. The
//!   builder takes it as input rather than reading the clock so that
//!   tests are deterministic; production callers feed
//!   `SystemTime::now()`.
//! - `tenant`, `user`, `role` — identity columns. Empty strings are
//!   allowed (e.g. embedded usage with no auth context) so the audit
//!   row still lands.
//! - `question` — verbatim user question.
//! - `sources_urns` — JSON array of stable source URNs (post-fusion,
//!   pre-redaction). Order is preserved from the input.
//! - `provider`, `model` — provider token and model id sent to the
//!   LLM. Both are recorded as the caller actually used them, not
//!   what the user requested, so the determinism contract (#400) and
//!   the capability fallback (#396) are auditable.
//! - `prompt_tokens`, `completion_tokens` — usage counters reported
//!   by the provider. Stored as `i64` (some providers can return 0).
//! - `cost_usd` — cost accrued for this call, `f64`. Always recorded
//!   even on cache hits (zero in that case).
//! - `answer_hash` — lowercase hex SHA-256 of the answer string.
//!   Deterministic; recorded regardless of `include_answer`.
//! - `citations` — JSON array of 1-indexed citation markers found in
//!   the answer (from `CitationParser`).
//! - `cache_hit` — boolean; `true` when answered from the answer
//!   cache (#403) without calling the LLM.
//! - `mode` — `"strict"` or `"lenient"`, the mode *effectively* used
//!   after any provider-capability fallback (#396).
//! - `temperature`, `seed` — determinism knobs actually sent to the
//!   provider. `null` means the selected provider does not support that
//!   knob, not that a default was forgotten.
//! - `validation_ok` — boolean; `true` iff the citation validator
//!   (#395) returned `Decision::Ok` for the final answer.
//! - `retry_count` — `0` or `1`. The strict-mode retry budget is
//!   pinned at one (#395), but we record the count so a future budget
//!   change doesn't silently corrupt the schema.
//! - `errors` — JSON array of `{kind, detail}` objects. Empty when
//!   the call succeeded.
//!
//! Conditional:
//!
//! - `answer` — full answer string. Only present when
//!   `Settings::include_answer == true`. Default is `false`; the
//!   `ask.audit.include_answer` setting flips it on per deployment.
//!   The shape change is explicit (key absent vs key present) so
//!   downstream consumers can detect it without sentinels.
//!
//! ## Why a deep module
//!
//! The schema is a contract: operators write dashboards against it,
//! retention purges read `ts` directly, replication forwarders
//! serialize it. Concentrating the build logic in one place — with
//! every field pinned by a test — keeps the contract honest. The
//! `execute_ask` glue can then call `AuditRecordBuilder::build(...)`
//! and treat the result as opaque key/value rows.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::json;
use crate::runtime::ai::strict_validator::{Mode, ValidationError, ValidationErrorKind};
use crate::serde_json::Value;

/// Deployment-level audit settings.
///
/// Surfaced via the `ask.audit.*` settings tree; threaded into the
/// builder so tests can pin both shapes without touching global
/// config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Settings {
    /// When `true`, store the full answer string under the `answer`
    /// key in addition to `answer_hash`. Default `false`.
    pub include_answer: bool,
}

/// All call state needed to render one audit row. Plain data —
/// borrowed where cheap, owned only for the fields the caller almost
/// always owns at insert time.
#[derive(Debug, Clone)]
pub struct CallState<'a> {
    /// Epoch nanoseconds. Injected by the caller (do not read the
    /// clock inside the builder).
    pub ts_nanos: i64,
    pub tenant: &'a str,
    pub user: &'a str,
    pub role: &'a str,
    pub question: &'a str,
    pub sources_urns: &'a [String],
    pub provider: &'a str,
    pub model: &'a str,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cost_usd: f64,
    /// The full LLM answer text. Always hashed; only stored when
    /// `Settings::include_answer == true`.
    pub answer: &'a str,
    /// 1-indexed citation markers parsed from the answer.
    pub citations: &'a [u32],
    pub cache_hit: bool,
    /// The mode effectively used — after provider capability fallback
    /// (#396), not the mode the user asked for.
    pub effective_mode: Mode,
    pub temperature: Option<f32>,
    pub seed: Option<u64>,
    pub validation_ok: bool,
    pub retry_count: u32,
    pub errors: &'a [ValidationError],
    /// Planner-first fields (ADR 0068 / #1747). `None` on the RAG path so
    /// the row shape is unchanged; `Some` on the planner path, where the
    /// audit row grows the routed intent, plan summary, and executed query.
    pub intent: Option<&'a str>,
    pub plan_summary: Option<&'a str>,
    pub executed_query: Option<&'a str>,
}

/// Produce one audit row, ready to insert into `red.ask.audit`.
///
/// The keys are stable (pinned by tests) and the value types match
/// what the storage layer expects for the collection's columns. The
/// `BTreeMap` ordering is alphabetical; downstream consumers MUST NOT
/// rely on insertion order, but operators reading raw rows benefit
/// from the predictable layout.
pub fn build(state: &CallState<'_>, settings: Settings) -> BTreeMap<&'static str, Value> {
    let mut row = BTreeMap::from([
        ("ts", json!(state.ts_nanos)),
        ("tenant", json!(state.tenant)),
        ("user", json!(state.user)),
        ("role", json!(state.role)),
        ("question", json!(state.question)),
        ("sources_urns", json!(state.sources_urns)),
        ("provider", json!(state.provider)),
        ("model", json!(state.model)),
        ("prompt_tokens", json!(state.prompt_tokens)),
        ("completion_tokens", json!(state.completion_tokens)),
        ("cost_usd", json!(state.cost_usd)),
        ("answer_hash", json!(answer_hash(state.answer))),
        ("citations", json!(state.citations)),
        ("cache_hit", json!(state.cache_hit)),
        ("mode", json!(mode_str(state.effective_mode))),
        (
            "temperature",
            state.temperature.map_or(Value::Null, |v| json!(v)),
        ),
        ("seed", state.seed.map_or(Value::Null, |v| json!(v))),
        ("validation_ok", json!(state.validation_ok)),
        ("retry_count", json!(state.retry_count)),
        (
            "errors",
            Value::Array(state.errors.iter().map(error_json).collect()),
        ),
    ]);
    if settings.include_answer {
        row.insert("answer", json!(state.answer));
    }
    for (k, v) in [
        ("intent", state.intent),
        ("plan_summary", state.plan_summary),
        ("executed_query", state.executed_query),
    ] {
        if let Some(val) = v {
            row.insert(k, json!(val));
        }
    }
    row
}

/// Lowercase hex SHA-256 of the answer text. Deterministic; the
/// audit row is identical for byte-equal answers regardless of when
/// or where the call ran.
pub fn answer_hash(answer: &str) -> String {
    use std::fmt::Write;
    let bytes = Sha256::digest(answer.as_bytes());
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn mode_str(mode: Mode) -> &'static str {
    match mode {
        Mode::Strict => "strict",
        Mode::Lenient => "lenient",
    }
}

fn error_kind_str(kind: ValidationErrorKind) -> &'static str {
    match kind {
        ValidationErrorKind::Malformed => "malformed",
        ValidationErrorKind::OutOfRange => "out_of_range",
    }
}

fn error_json(err: &ValidationError) -> Value {
    json!({
        "kind": error_kind_str(err.kind),
        "detail": err.detail,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_state<'a>(
        question: &'a str,
        urns: &'a [String],
        answer: &'a str,
        citations: &'a [u32],
        errors: &'a [ValidationError],
    ) -> CallState<'a> {
        CallState {
            ts_nanos: 1_700_000_000_000_000_000,
            tenant: "acme",
            user: "alice",
            role: "analyst",
            question,
            sources_urns: urns,
            provider: "openai",
            model: "gpt-4o-mini",
            prompt_tokens: 123,
            completion_tokens: 45,
            cost_usd: 0.0012,
            answer,
            citations,
            cache_hit: false,
            effective_mode: Mode::Strict,
            temperature: Some(0.0),
            seed: Some(42),
            validation_ok: true,
            retry_count: 0,
            errors,
            intent: None,
            plan_summary: None,
            executed_query: None,
        }
    }

    fn build_empty(
        q: &str,
        ans: &str,
        settings: Settings,
        f: impl FnOnce(&mut CallState<'_>),
    ) -> std::collections::BTreeMap<&'static str, Value> {
        let (u, c, e) = (Vec::new(), Vec::new(), Vec::new());
        let mut s = base_state(q, &u, ans, &c, &e);
        f(&mut s);
        build(&s, settings)
    }

    #[test]
    fn planner_fields_present_only_when_set() {
        let row = build_empty("q?", "answer", Settings::default(), |_| {});
        assert!(
            !row.contains_key("intent")
                && !row.contains_key("plan_summary")
                && !row.contains_key("executed_query")
        );
        let row = build_empty("q?", "answer", Settings::default(), |s| {
            s.intent = Some("factual");
            s.plan_summary = Some("intent=factual; query=SELECT * FROM t WHERE a = 'x'");
            s.executed_query = Some("SELECT * FROM t WHERE a = 'x'");
        });
        assert_eq!(
            (
                row.get("intent"),
                row.get("executed_query"),
                row.contains_key("plan_summary")
            ),
            (
                Some(&json!("factual")),
                Some(&json!("SELECT * FROM t WHERE a = 'x'")),
                true
            )
        );
    }

    #[test]
    fn answer_hash_is_deterministic_sha256() {
        assert_eq!(
            answer_hash(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn answer_hash_known_value_for_short_string() {
        assert_eq!(
            answer_hash("hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn answer_hash_repeated_calls_byte_equal() {
        assert_eq!(
            answer_hash("the cat sat on the mat"),
            answer_hash("the cat sat on the mat")
        );
    }

    #[test]
    fn answer_hash_differs_for_differing_input() {
        assert_ne!(answer_hash("a"), answer_hash("b"));
    }

    #[test]
    fn build_emits_every_required_field() {
        let (urns, cits, errs) = (
            vec!["urn:a".into(), "urn:b".into()],
            vec![1u32, 2],
            Vec::new(),
        );
        let row = build(
            &base_state("q?", &urns, "answer text", &cits, &errs),
            Settings::default(),
        );
        for key in [
            "ts",
            "tenant",
            "user",
            "role",
            "question",
            "sources_urns",
            "provider",
            "model",
            "prompt_tokens",
            "completion_tokens",
            "cost_usd",
            "answer_hash",
            "citations",
            "cache_hit",
            "mode",
            "temperature",
            "seed",
            "validation_ok",
            "retry_count",
            "errors",
        ] {
            assert!(row.contains_key(key), "missing `{key}`");
        }
    }

    #[test]
    fn build_field_values_match_state() {
        let (urns, cits, errs) = (vec!["urn:x".into()], vec![3u32], Vec::new());
        let row = build(
            &base_state("why?", &urns, "because", &cits, &errs),
            Settings::default(),
        );
        let ah = answer_hash("because");
        for (k, exp) in [
            ("ts", json!(1_700_000_000_000_000_000_i64)),
            ("tenant", json!("acme")),
            ("user", json!("alice")),
            ("role", json!("analyst")),
            ("question", json!("why?")),
            ("sources_urns", json!(["urn:x"])),
            ("provider", json!("openai")),
            ("model", json!("gpt-4o-mini")),
            ("prompt_tokens", json!(123)),
            ("completion_tokens", json!(45)),
            ("cost_usd", json!(0.0012)),
            ("answer_hash", json!(ah)),
            ("citations", json!([3])),
            ("cache_hit", json!(false)),
            ("mode", json!("strict")),
            ("temperature", json!(0.0)),
            ("seed", json!(42u64)),
            ("validation_ok", json!(true)),
            ("retry_count", json!(0)),
            ("errors", json!([])),
        ] {
            assert_eq!(row[k], exp, "{k}");
        }
    }

    #[test]
    fn unsupported_determinism_knobs_are_recorded_as_null() {
        let row = build_empty("q", "a", Settings::default(), |s| {
            s.temperature = None;
            s.seed = None;
        });
        assert_eq!(
            (&row["temperature"], &row["seed"]),
            (&Value::Null, &Value::Null)
        );
    }

    #[test]
    fn answer_field_absent_by_default() {
        let row = build_empty("q", "secret answer", Settings::default(), |_| {});
        assert!(
            !row.contains_key("answer")
                && row["answer_hash"] == json!(answer_hash("secret answer"))
        );
    }

    #[test]
    fn answer_field_present_when_include_answer_set() {
        let row = build_empty(
            "q",
            "full text",
            Settings {
                include_answer: true,
            },
            |_| {},
        );
        assert_eq!(
            (&row["answer"], &row["answer_hash"]),
            (&json!("full text"), &json!(answer_hash("full text")))
        );
    }

    #[test]
    fn lenient_mode_serializes_as_lenient_string() {
        let row = build_empty("q", "a", Settings::default(), |s| {
            s.effective_mode = Mode::Lenient
        });
        assert_eq!(row["mode"], json!("lenient"));
    }

    #[test]
    fn errors_round_trip_with_kind_and_detail() {
        let errors = vec![
            ValidationError {
                kind: ValidationErrorKind::Malformed,
                detail: "empty marker body".into(),
            },
            ValidationError {
                kind: ValidationErrorKind::OutOfRange,
                detail: "marker [^9] references source #9".into(),
            },
        ];
        let (u, c) = (Vec::new(), Vec::new());
        let mut s = base_state("q", &u, "a", &c, &errors);
        s.validation_ok = false;
        s.retry_count = 1;
        let row = build(&s, Settings::default());
        assert_eq!(
            (&row["validation_ok"], &row["retry_count"]),
            (&json!(false), &json!(1))
        );
        assert_eq!(
            row["errors"],
            json!([
                json!({"kind": "malformed", "detail": "empty marker body"}),
                json!({"kind": "out_of_range", "detail": "marker [^9] references source #9"}),
            ])
        );
    }

    #[test]
    fn cache_hit_recorded() {
        let row = build_empty("q", "cached", Settings::default(), |s| {
            s.cache_hit = true;
            s.prompt_tokens = 0;
            s.completion_tokens = 0;
            s.cost_usd = 0.0;
        });
        assert_eq!(
            (&row["cache_hit"], &row["cost_usd"], &row["prompt_tokens"]),
            (&json!(true), &json!(0.0), &json!(0))
        );
    }

    #[test]
    fn empty_identity_fields_allowed() {
        let row = build_empty("q", "a", Settings::default(), |s| {
            s.tenant = "";
            s.user = "";
            s.role = "";
        });
        assert_eq!(
            (&row["tenant"], &row["user"], &row["role"]),
            (&json!(""), &json!(""), &json!(""))
        );
    }

    #[test]
    fn empty_sources_serializes_as_empty_array() {
        let row = build_empty("q", "a", Settings::default(), |_| {});
        assert_eq!(
            (&row["sources_urns"], &row["citations"], &row["errors"]),
            (&json!([]), &json!([]), &json!([]))
        );
    }

    #[test]
    fn sources_order_preserved() {
        let (u, c, e) = (
            vec!["urn:c".into(), "urn:a".into(), "urn:b".into()],
            Vec::new(),
            Vec::new(),
        );
        assert_eq!(
            build(&base_state("q", &u, "a", &c, &e), Settings::default())["sources_urns"],
            json!(["urn:c", "urn:a", "urn:b"])
        );
    }

    #[test]
    fn build_is_deterministic_across_calls() {
        let (u, c, e) = (vec!["urn:a".into()], vec![1u32], Vec::new());
        let s = base_state("q", &u, "a", &c, &e);
        assert_eq!(
            build(&s, Settings::default()),
            build(&s, Settings::default())
        );
    }
}
