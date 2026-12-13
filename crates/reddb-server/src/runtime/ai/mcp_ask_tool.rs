//! `McpAskTool` — pure descriptor + arg parser for exposing
//! `ASK '...'` as an MCP tool (issue #409, PRD #391).
//!
//! Deep module: no I/O, no transport. The MCP server wiring owns
//! tool-registration plumbing, the per-call dispatch into
//! `execute_ask`, and any progressive-response framing. This module
//! owns "what's the tool's JSON-Schema?" and "given an MCP `arguments`
//! payload, are the inputs well-formed, and what did the caller
//! ask for?".
//!
//! Two halves:
//!
//! 1. [`descriptor`] returns the full tool record — `name`,
//!    `description`, `inputSchema` (JSON Schema draft-07 compatible).
//!    Pinned by tests so the wire shape can't silently drift when a
//!    field is renamed.
//! 2. [`parse`] takes the MCP `arguments` object and returns either a
//!    fully-typed [`AskInvocation`] or a typed [`ParseError`] naming
//!    the offending field and the contract that failed. Mapping
//!    errors → MCP error frames is the wiring layer's job.
//!
//! ## Why a deep module
//!
//! MCP clients call this tool with arbitrary JSON — wrong types,
//! out-of-range numbers, both `cache` and `nocache` set, missing
//! `question`. Drifting the validation rules between the SQL surface
//! (`ASK '...' LIMIT N STRICT OFF`) and the MCP surface would let a
//! tool call set a value that the SQL parser rejects, surfacing
//! confusing errors deep in the pipeline. Pinning the parser here
//! keeps the two surfaces aligned by construction: every option this
//! module accepts MUST also be a recognised SQL clause; tests pin
//! that 1:1 mapping.
//!
//! ## Option parity with SQL
//!
//! `ASK '...'` SQL options accepted, per #395/#396/#398/#400/#401/#403:
//!
//! | SQL                       | MCP option key   | Type           |
//! |---------------------------|------------------|----------------|
//! | `STRICT ON|OFF`           | `strict`         | `bool`         |
//! | `USING <provider>`        | `using`          | `string`       |
//! | `MODEL <name>`            | `model`          | `string`       |
//! | `LIMIT <n>`               | `limit`          | `u32` 1..=200  |
//! | `MIN_SCORE <f>`           | `min_score`      | `f64` 0..=1    |
//! | `DEPTH <n>`               | `depth`          | `u32` 0..=10   |
//! | `TEMPERATURE <f>`         | `temperature`    | `f64` 0..=2    |
//! | `SEED <n>`                | `seed`           | `u64`          |
//! | `CACHE TTL '5m'`          | `cache.ttl`      | duration str   |
//! | `NOCACHE`                 | `nocache`        | `bool` (true)  |
//!
//! `cache` and `nocache` are mutually exclusive (a single ASK call
//! either caches with a TTL or skips the cache; both is nonsensical
//! and the SQL parser already rejects it, so the MCP parser must too).

use crate::serde_json::{Map, Value};

/// MCP tool name. Pinned — clients hard-code this.
pub const TOOL_NAME: &str = "reddb.ask";

/// JSON-Schema draft used in `inputSchema.$schema`. Draft-07 is what
/// the MCP spec assumes and what every MCP client validates against.
pub const SCHEMA_DRAFT: &str = "http://json-schema.org/draft-07/schema#";

/// Caller-facing limits. Pinned at module level so a future change is
/// visible in one place and asserted by tests.
pub const LIMIT_MIN: u32 = 1;
pub const LIMIT_MAX: u32 = 200;
pub const LIMIT_DEFAULT: u32 = 20;
pub const DEPTH_MIN: u32 = 0;
pub const DEPTH_MAX: u32 = 10;
pub const DEPTH_DEFAULT: u32 = 2;
pub const MIN_SCORE_MIN: f64 = 0.0;
pub const MIN_SCORE_MAX: f64 = 1.0;
pub const TEMPERATURE_MIN: f64 = 0.0;
pub const TEMPERATURE_MAX: f64 = 2.0;

/// One MCP tool call's parsed, validated arguments. Every field bar
/// `question` is optional — the engine applies defaults downstream
/// (DeterminismDecider, RrfFuser, etc.), and `None` here means "no
/// override, use the engine default" rather than "use zero".
#[derive(Debug, Clone, PartialEq)]
pub struct AskInvocation {
    pub question: String,
    pub strict: Option<bool>,
    pub using: Option<String>,
    pub model: Option<String>,
    pub limit: Option<u32>,
    pub min_score: Option<f64>,
    pub depth: Option<u32>,
    pub temperature: Option<f64>,
    pub seed: Option<u64>,
    pub cache_ttl: Option<String>,
    pub nocache: Option<bool>,
}

impl AskInvocation {
    /// Render this validated MCP invocation as canonical RQL for a remote
    /// RedDB endpoint. The remote server parses and executes the statement
    /// under the credential carried by the connector, so MCP never creates a
    /// second authorization path for ASK.
    pub fn to_rql(&self) -> String {
        use std::fmt::Write;
        let mut rql = format!("ASK {}", quote_rql_string(&self.question));
        if let Some(p) = self.using.as_deref() {
            let _ = write!(rql, " USING {}", quote_rql_string(p));
        }
        if let Some(m) = self.model.as_deref() {
            let _ = write!(rql, " MODEL {}", quote_rql_string(m));
        }
        if let Some(n) = self.limit {
            let _ = write!(rql, " LIMIT {n}");
        }
        if let Some(f) = self.min_score {
            let _ = write!(rql, " MIN_SCORE {f}");
        }
        if let Some(n) = self.depth {
            let _ = write!(rql, " DEPTH {n}");
        }
        if let Some(f) = self.temperature {
            let _ = write!(rql, " TEMPERATURE {f}");
        }
        if let Some(n) = self.seed {
            let _ = write!(rql, " SEED {n}");
        }
        if let Some(s) = self.strict {
            rql.push_str(if s { " STRICT ON" } else { " STRICT OFF" });
        }
        if let Some(ttl) = self.cache_ttl.as_deref() {
            let _ = write!(rql, " CACHE TTL {}", quote_rql_string(ttl));
        } else if matches!(self.nocache, Some(true)) {
            rql.push_str(" NOCACHE");
        }
        rql
    }
}

fn quote_rql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Typed parse failures. Each variant names the offending JSON path
/// (e.g. `options.limit`) so the wiring layer can echo it back in
/// the MCP error frame without rebuilding the string.
#[derive(Debug, Clone, PartialEq)]
pub enum ParseError {
    /// `arguments` is not a JSON object.
    NotAnObject,
    /// `question` missing or empty after trim.
    MissingQuestion,
    /// `question` is present but not a string.
    QuestionWrongType,
    /// An option carries the wrong JSON type.
    WrongType {
        path: String,
        expected: &'static str,
    },
    /// A numeric option is outside its declared range.
    OutOfRange { path: String, detail: String },
    /// Both `cache` and `nocache` were set.
    CacheAndNocache,
    /// An unknown key was sent under `options`. Strict to catch
    /// typos like `tempurature` early.
    UnknownOption { path: String },
}

/// Build the MCP tool descriptor. Stable JSON; safe to cache.
///
/// Shape:
/// ```json
/// {
///   "name": "reddb.ask",
///   "description": "...",
///   "inputSchema": { "$schema": "...", "type": "object", ... }
/// }
/// ```
pub fn descriptor() -> Value {
    obj([
        ("name", Value::String(TOOL_NAME.into())),
        ("description", Value::String(description_text())),
        ("inputSchema", input_schema()),
    ])
}

fn description_text() -> String {
    "Grounded question-answering against the RedDB engine. \
     Runs `ASK '<question>'` with hybrid retrieval (BM25 + vector + graph), \
     returns an answer with inline `[^N]` citations and a `sources_flat` list \
     of URNs backing each citation. Validation is strict by default — answers \
     that cite out-of-range sources are retried once, then rejected. Honour \
     the citations: every factual claim in `answer` is grounded in \
     `sources_flat[N-1]`."
        .to_string()
}

fn input_schema() -> Value {
    obj([
        ("$schema", Value::String(SCHEMA_DRAFT.into())),
        ("type", Value::String("object".into())),
        ("additionalProperties", Value::Bool(false)),
        (
            "required",
            Value::Array(vec![Value::String("question".into())]),
        ),
        (
            "properties",
            obj([
                (
                    "question",
                    string_prop("The natural-language question to ground."),
                ),
                ("options", options_schema()),
            ]),
        ),
    ])
}

fn options_schema() -> Value {
    let cache = obj([
        ("type", Value::String("object".into())),
        ("additionalProperties", Value::Bool(false)),
        ("required", Value::Array(vec![Value::String("ttl".into())])),
        (
            "properties",
            obj([(
                "ttl",
                string_prop("TTL string accepted by the parser, e.g. \"5m\", \"1h\"."),
            )]),
        ),
    ]);
    obj([
        ("type", Value::String("object".into())),
        ("additionalProperties", Value::Bool(false)),
        ("description", Value::String("Per-call overrides mirroring `ASK '...'` SQL clauses. All fields optional.".into())),
        ("properties", obj([
            ("strict", bool_prop("If false, retry-on-citation-mismatch is disabled and warnings are surfaced instead of errors.")),
            ("using", string_prop("Provider token override (e.g. \"openai\", \"anthropic\").")),
            ("model", string_prop("Specific model id to invoke.")),
            ("limit", ranged_int(LIMIT_MIN, LIMIT_MAX, LIMIT_DEFAULT, "Total source budget after RRF fusion.")),
            ("min_score", ranged_num(MIN_SCORE_MIN, MIN_SCORE_MAX, "Per-bucket score floor applied before RRF.")),
            ("depth", ranged_int(DEPTH_MIN, DEPTH_MAX, DEPTH_DEFAULT, "Graph traversal depth for the graph bucket.")),
            ("temperature", ranged_num(TEMPERATURE_MIN, TEMPERATURE_MAX, "Sampling temperature. Default 0 for determinism.")),
            ("seed", obj([
                ("type", Value::String("integer".into())),
                ("minimum", Value::Number(0.0)),
                ("description", Value::String("Per-call seed override. Default is derived from question + sources fingerprint.".into())),
            ])),
            ("cache", cache),
            ("nocache", bool_prop("If true, bypasses the answer cache for this call. Mutually exclusive with `cache`.")),
        ])),
    ])
}

fn obj<const N: usize>(entries: [(&'static str, Value); N]) -> Value {
    let mut m = Map::new();
    for (k, v) in entries {
        m.insert(k.to_string(), v);
    }
    Value::Object(m)
}

fn bool_prop(desc: &str) -> Value {
    obj([
        ("type", Value::String("boolean".into())),
        ("description", Value::String(desc.into())),
    ])
}

fn string_prop(desc: &str) -> Value {
    obj([
        ("type", Value::String("string".into())),
        ("minLength", Value::Number(1.0)),
        ("description", Value::String(desc.into())),
    ])
}

fn ranged_int(min: u32, max: u32, default: u32, desc: &str) -> Value {
    obj([
        ("type", Value::String("integer".into())),
        ("minimum", Value::Number(min as f64)),
        ("maximum", Value::Number(max as f64)),
        ("default", Value::Number(default as f64)),
        ("description", Value::String(desc.into())),
    ])
}

fn ranged_num(min: f64, max: f64, desc: &str) -> Value {
    obj([
        ("type", Value::String("number".into())),
        ("minimum", Value::Number(min)),
        ("maximum", Value::Number(max)),
        ("description", Value::String(desc.into())),
    ])
}

/// Validate and convert MCP `arguments` into a typed
/// [`AskInvocation`]. The function is total: every input either
/// becomes an `AskInvocation` or a typed `ParseError`. No panics, no
/// silent coercion, no defaulting (defaulting is the engine's job).
pub fn parse(args: &Value) -> Result<AskInvocation, ParseError> {
    let obj = match args {
        Value::Object(m) => m,
        _ => return Err(ParseError::NotAnObject),
    };

    let question = match obj.get("question") {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(ParseError::MissingQuestion);
            }
            // Preserve original (untrimmed) so downstream pipelines
            // see exactly what the caller sent. Trim is a non-empty
            // check, not a normalization.
            s.clone()
        }
        Some(_) => return Err(ParseError::QuestionWrongType),
        None => return Err(ParseError::MissingQuestion),
    };

    let mut inv = AskInvocation {
        question,
        strict: None,
        using: None,
        model: None,
        limit: None,
        min_score: None,
        depth: None,
        temperature: None,
        seed: None,
        cache_ttl: None,
        nocache: None,
    };

    for (key, _) in obj.iter() {
        if key != "question" && key != "options" {
            return Err(ParseError::UnknownOption { path: key.clone() });
        }
    }

    if let Some(opts_v) = obj.get("options") {
        let opts = match opts_v {
            Value::Object(m) => m,
            _ => {
                return Err(ParseError::WrongType {
                    path: "options".into(),
                    expected: "object",
                });
            }
        };
        parse_options(opts, &mut inv)?;
    }

    if inv.cache_ttl.is_some() && matches!(inv.nocache, Some(true)) {
        return Err(ParseError::CacheAndNocache);
    }

    Ok(inv)
}

fn parse_options(opts: &Map<String, Value>, inv: &mut AskInvocation) -> Result<(), ParseError> {
    for (key, val) in opts.iter() {
        match key.as_str() {
            "strict" => inv.strict = Some(expect_bool(val, "options.strict")?),
            "using" => inv.using = Some(expect_nonempty_string(val, "options.using")?),
            "model" => inv.model = Some(expect_nonempty_string(val, "options.model")?),
            "limit" => {
                inv.limit = Some(expect_ranged_u32(
                    val,
                    "options.limit",
                    LIMIT_MIN,
                    LIMIT_MAX,
                )?)
            }
            "min_score" => {
                inv.min_score = Some(expect_ranged_f64(
                    val,
                    "options.min_score",
                    MIN_SCORE_MIN,
                    MIN_SCORE_MAX,
                )?)
            }
            "depth" => {
                inv.depth = Some(expect_ranged_u32(
                    val,
                    "options.depth",
                    DEPTH_MIN,
                    DEPTH_MAX,
                )?)
            }
            "temperature" => {
                inv.temperature = Some(expect_ranged_f64(
                    val,
                    "options.temperature",
                    TEMPERATURE_MIN,
                    TEMPERATURE_MAX,
                )?)
            }
            "seed" => inv.seed = Some(expect_u64(val, "options.seed")?),
            "cache" => {
                let Value::Object(m) = val else {
                    return Err(ParseError::WrongType {
                        path: "options.cache".into(),
                        expected: "object",
                    });
                };
                let ttl = match m.get("ttl") {
                    Some(v) => expect_nonempty_string(v, "options.cache.ttl")?,
                    None => {
                        return Err(ParseError::WrongType {
                            path: "options.cache.ttl".into(),
                            expected: "string",
                        })
                    }
                };
                if let Some(k) = m.keys().find(|k| k.as_str() != "ttl") {
                    return Err(ParseError::UnknownOption {
                        path: format!("options.cache.{k}"),
                    });
                }
                inv.cache_ttl = Some(ttl);
            }
            "nocache" => inv.nocache = Some(expect_bool(val, "options.nocache")?),
            other => {
                return Err(ParseError::UnknownOption {
                    path: format!("options.{other}"),
                })
            }
        }
    }
    Ok(())
}

fn expect_ranged_u32(v: &Value, path: &str, min: u32, max: u32) -> Result<u32, ParseError> {
    let n = expect_u32(v, path)?;
    if !(min..=max).contains(&n) {
        return Err(ParseError::OutOfRange {
            path: path.into(),
            detail: format!("must be in {min}..={max}"),
        });
    }
    Ok(n)
}

fn expect_ranged_f64(v: &Value, path: &str, min: f64, max: f64) -> Result<f64, ParseError> {
    let f = expect_f64(v, path)?;
    if !(min..=max).contains(&f) {
        return Err(ParseError::OutOfRange {
            path: path.into(),
            detail: format!("must be in {min}..={max}"),
        });
    }
    Ok(f)
}

fn expect_bool(v: &Value, path: &str) -> Result<bool, ParseError> {
    match v {
        Value::Bool(b) => Ok(*b),
        _ => Err(ParseError::WrongType {
            path: path.into(),
            expected: "boolean",
        }),
    }
}

fn expect_nonempty_string(v: &Value, path: &str) -> Result<String, ParseError> {
    match v {
        Value::String(s) if !s.is_empty() => Ok(s.clone()),
        Value::String(_) => Err(ParseError::OutOfRange {
            path: path.into(),
            detail: "must be a non-empty string".into(),
        }),
        _ => Err(ParseError::WrongType {
            path: path.into(),
            expected: "string",
        }),
    }
}

fn expect_u32(v: &Value, path: &str) -> Result<u32, ParseError> {
    let n = expect_integer(v, path)?;
    if n < 0 || n > u32::MAX as i128 {
        return Err(ParseError::OutOfRange {
            path: path.into(),
            detail: format!("must fit in u32 (0..={})", u32::MAX),
        });
    }
    Ok(n as u32)
}

fn expect_u64(v: &Value, path: &str) -> Result<u64, ParseError> {
    let n = expect_integer(v, path)?;
    if n < 0 || n > u64::MAX as i128 {
        return Err(ParseError::OutOfRange {
            path: path.into(),
            detail: format!("must fit in u64 (0..={})", u64::MAX),
        });
    }
    Ok(n as u64)
}

fn expect_integer(v: &Value, path: &str) -> Result<i128, ParseError> {
    match v {
        Value::Integer(n) => Ok(*n as i128),
        Value::Number(n) => {
            if !n.is_finite() || n.fract() != 0.0 {
                return Err(ParseError::WrongType {
                    path: path.into(),
                    expected: "integer",
                });
            }
            Ok(*n as i128)
        }
        _ => Err(ParseError::WrongType {
            path: path.into(),
            expected: "integer",
        }),
    }
}

fn expect_f64(v: &Value, path: &str) -> Result<f64, ParseError> {
    match v {
        Value::Integer(n) => Ok(*n as f64),
        Value::Number(n) if n.is_finite() => Ok(*n),
        Value::Number(_) => Err(ParseError::WrongType {
            path: path.into(),
            expected: "finite number",
        }),
        _ => Err(ParseError::WrongType {
            path: path.into(),
            expected: "number",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(s: &str) -> Value {
        crate::utils::json::parse_json(s)
            .expect("valid test json")
            .into()
    }
    fn parse_str(s: &str) -> Result<AskInvocation, ParseError> {
        parse(&json(s))
    }
    fn schema_opts() -> Value {
        descriptor()
            .get("inputSchema")
            .unwrap()
            .get("properties")
            .unwrap()
            .get("options")
            .cloned()
            .unwrap()
    }

    #[test]
    fn descriptor_top_level_keys_pinned() {
        let d = descriptor();
        let mut keys: Vec<_> = d.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort();
        assert_eq!(keys, vec!["description", "inputSchema", "name"]);
    }

    #[test]
    fn descriptor_name_is_reddb_ask() {
        assert_eq!(
            descriptor().get("name").and_then(|v| v.as_str()),
            Some("reddb.ask")
        );
        assert_eq!(TOOL_NAME, "reddb.ask");
    }

    #[test]
    fn description_emphasises_grounding() {
        let desc = descriptor()
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap()
            .to_string();
        assert!(
            desc.contains("citation") && desc.contains("sources_flat") && desc.contains("URN"),
            "{desc}"
        );
    }

    #[test]
    fn input_schema_requires_question_only() {
        let req = descriptor()
            .get("inputSchema")
            .unwrap()
            .get("required")
            .cloned()
            .unwrap();
        let arr = req.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0].as_str(), Some("question"));
    }

    #[test]
    fn input_schema_rejects_additional_properties() {
        assert_eq!(
            descriptor()
                .get("inputSchema")
                .unwrap()
                .get("additionalProperties")
                .and_then(|v| v.as_bool()),
            Some(false)
        );
        assert_eq!(
            schema_opts()
                .get("additionalProperties")
                .and_then(|v| v.as_bool()),
            Some(false)
        );
    }

    #[test]
    fn input_schema_options_keys_match_parser() {
        let props = schema_opts().get("properties").cloned().unwrap();
        let mut keys: Vec<_> = props
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort();
        assert_eq!(
            keys,
            vec![
                "cache",
                "depth",
                "limit",
                "min_score",
                "model",
                "nocache",
                "seed",
                "strict",
                "temperature",
                "using"
            ]
        );
    }

    #[test]
    fn input_schema_ranges_pinned() {
        let props = schema_opts().get("properties").cloned().unwrap();
        let num = |k: &str, f: &str| props.get(k).unwrap().get(f).and_then(|v| v.as_f64());
        assert_eq!(
            (
                num("limit", "minimum"),
                num("limit", "maximum"),
                num("limit", "default")
            ),
            (Some(1.0), Some(200.0), Some(20.0))
        );
        assert_eq!(
            (
                num("depth", "minimum"),
                num("depth", "maximum"),
                num("temperature", "maximum")
            ),
            (Some(0.0), Some(10.0), Some(2.0))
        );
    }

    #[test]
    fn descriptor_is_deterministic() {
        assert_eq!(
            descriptor().to_string_compact(),
            descriptor().to_string_compact()
        );
    }

    #[test]
    fn parse_minimal_question_only() {
        let inv = parse_str(r#"{"question":"hi"}"#).unwrap();
        assert_eq!(inv.question, "hi");
        assert!(inv.strict.is_none() && inv.limit.is_none() && inv.cache_ttl.is_none());
    }

    #[test]
    fn parse_full_options() {
        let inv = parse_str(r#"{"question":"What is the cap of X?","options":{"strict":false,"using":"openai","model":"gpt-4o-mini","limit":50,"min_score":0.7,"depth":2,"temperature":0,"seed":42,"cache":{"ttl":"5m"}}}"#).unwrap();
        assert_eq!(
            (
                inv.strict,
                inv.using.as_deref(),
                inv.model.as_deref(),
                inv.limit,
                inv.min_score
            ),
            (
                Some(false),
                Some("openai"),
                Some("gpt-4o-mini"),
                Some(50),
                Some(0.7)
            )
        );
        assert_eq!(
            (
                inv.depth,
                inv.temperature,
                inv.seed,
                inv.cache_ttl.as_deref(),
                inv.nocache
            ),
            (Some(2), Some(0.0), Some(42), Some("5m"), None)
        );
    }

    #[test]
    fn parse_nocache_alone() {
        let inv = parse_str(r#"{"question":"q","options":{"nocache":true}}"#).unwrap();
        assert_eq!((inv.nocache, inv.cache_ttl), (Some(true), None));
    }

    #[test]
    fn parse_preserves_untrimmed_question() {
        assert_eq!(
            parse_str(r#"{"question":"  hi  "}"#).unwrap().question,
            "  hi  "
        );
    }

    #[test]
    fn parse_seed_zero_preserved() {
        assert_eq!(
            parse_str(r#"{"question":"q","options":{"seed":0}}"#)
                .unwrap()
                .seed,
            Some(0)
        );
    }

    #[test]
    fn parse_temperature_zero_preserved() {
        assert_eq!(
            parse_str(r#"{"question":"q","options":{"temperature":0}}"#)
                .unwrap()
                .temperature,
            Some(0.0)
        );
    }

    #[test]
    fn parse_rejects_non_object_args() {
        assert_eq!(parse_str("[]").unwrap_err(), ParseError::NotAnObject);
    }

    #[test]
    fn parse_rejects_missing_question() {
        assert_eq!(parse_str("{}").unwrap_err(), ParseError::MissingQuestion);
    }

    #[test]
    fn parse_rejects_empty_question() {
        assert_eq!(
            parse_str(r#"{"question":"   "}"#).unwrap_err(),
            ParseError::MissingQuestion
        );
    }

    #[test]
    fn parse_rejects_non_string_question() {
        assert_eq!(
            parse_str(r#"{"question":42}"#).unwrap_err(),
            ParseError::QuestionWrongType
        );
    }

    #[test]
    fn parse_rejects_unknown_top_level_key() {
        assert_eq!(
            parse_str(r#"{"question":"q","extra":1}"#).unwrap_err(),
            ParseError::UnknownOption {
                path: "extra".into()
            }
        );
    }

    #[test]
    fn parse_rejects_unknown_option_key() {
        assert_eq!(
            parse_str(r#"{"question":"q","options":{"tempurature":0}}"#).unwrap_err(),
            ParseError::UnknownOption {
                path: "options.tempurature".into()
            }
        );
    }

    #[test]
    fn parse_rejects_options_not_object() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":"strict"}"#).unwrap_err(), ParseError::WrongType { path, expected } if path == "options" && expected == "object")
        );
    }

    #[test]
    fn parse_rejects_limit_out_of_range_high() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"limit":201}}"#).unwrap_err(), ParseError::OutOfRange { path, .. } if path == "options.limit")
        );
    }

    #[test]
    fn parse_rejects_limit_zero() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"limit":0}}"#).unwrap_err(), ParseError::OutOfRange { path, .. } if path == "options.limit")
        );
    }

    #[test]
    fn parse_rejects_min_score_above_one() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"min_score":1.5}}"#).unwrap_err(), ParseError::OutOfRange { path, .. } if path == "options.min_score")
        );
    }

    #[test]
    fn parse_rejects_temperature_negative() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"temperature":-0.1}}"#).unwrap_err(), ParseError::OutOfRange { path, .. } if path == "options.temperature")
        );
    }

    #[test]
    fn parse_rejects_non_integer_seed() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"seed":1.5}}"#).unwrap_err(), ParseError::WrongType { path, expected } if path == "options.seed" && expected == "integer")
        );
    }

    #[test]
    fn parse_rejects_negative_seed() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"seed":-1}}"#).unwrap_err(), ParseError::OutOfRange { path, .. } if path == "options.seed")
        );
    }

    #[test]
    fn parse_rejects_cache_without_ttl() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"cache":{}}}"#).unwrap_err(), ParseError::WrongType { path, expected } if path == "options.cache.ttl" && expected == "string")
        );
    }

    #[test]
    fn parse_rejects_cache_extra_key() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"cache":{"ttl":"5m","mode":"sliding"}}}"#).unwrap_err(), ParseError::UnknownOption { path } if path == "options.cache.mode")
        );
    }

    #[test]
    fn parse_rejects_cache_and_nocache_together() {
        assert_eq!(
            parse_str(r#"{"question":"q","options":{"cache":{"ttl":"5m"},"nocache":true}}"#)
                .unwrap_err(),
            ParseError::CacheAndNocache
        );
    }

    #[test]
    fn parse_allows_nocache_false_with_cache() {
        let inv = parse_str(r#"{"question":"q","options":{"cache":{"ttl":"5m"},"nocache":false}}"#)
            .unwrap();
        assert_eq!(
            (inv.cache_ttl.as_deref(), inv.nocache),
            (Some("5m"), Some(false))
        );
    }

    #[test]
    fn parse_rejects_empty_using_string() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"using":""}}"#).unwrap_err(), ParseError::OutOfRange { path, .. } if path == "options.using")
        );
    }

    #[test]
    fn parse_rejects_using_wrong_type() {
        assert!(
            matches!(parse_str(r#"{"question":"q","options":{"using":1}}"#).unwrap_err(), ParseError::WrongType { path, expected } if path == "options.using" && expected == "string")
        );
    }

    #[test]
    fn parse_is_deterministic() {
        let v = json(r#"{"question":"q","options":{"strict":true,"limit":10,"seed":7}}"#);
        assert_eq!(parse(&v).unwrap(), parse(&v).unwrap());
    }

    #[test]
    fn remote_rql_rendering_escapes_question_and_option_literals() {
        let inv = parse_str(r#"{"question":"who owns passport O'Reilly?","options":{"using":"openrouter,openai","model":"vendor's-model","limit":7,"min_score":0.75,"depth":2,"temperature":0,"seed":42,"strict":true,"cache":{"ttl":"5m"}}}"#).unwrap();
        let rql = inv.to_rql();
        assert_eq!(rql, "ASK 'who owns passport O''Reilly?' USING 'openrouter,openai' MODEL 'vendor''s-model' LIMIT 7 MIN_SCORE 0.75 DEPTH 2 TEMPERATURE 0 SEED 42 STRICT ON CACHE TTL '5m'");
        reddb_rql::modes::parse_multi(&rql).expect("valid RQL");
    }

    #[test]
    fn remote_rql_rendering_preserves_nocache_and_lenient_mode() {
        let inv = parse_str(
            r#"{"question":"summarize incidents","options":{"strict":false,"nocache":true}}"#,
        )
        .unwrap();
        assert_eq!(inv.to_rql(), "ASK 'summarize incidents' STRICT OFF NOCACHE");
    }
}
