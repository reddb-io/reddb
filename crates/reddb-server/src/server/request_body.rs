use super::*;
use crate::runtime::{
    MAX_BOOKMARK_WAIT_TIMEOUT_MS, MAX_QUERY_MIN_BOOKMARK_BYTES, MAX_QUERY_OPERATION_ID_BYTES,
};

struct RawBodyQueryRequest {
    query: String,
    entity_types: Option<Vec<String>>,
    capabilities: Option<Vec<String>>,
    commit_policy: Option<crate::replication::CommitPolicy>,
    params: Option<Vec<crate::runtime::query_request::ParamValue>>,
    operation_id: Option<String>,
    operation_created_at_ms: Option<u64>,
    allow_partial_regions: Option<bool>,
    range_trace: Option<bool>,
    min_bookmark: Option<String>,
    bookmark_wait_timeout_ms: Option<u64>,
    causal_fallback: Option<String>,
}

pub(crate) fn extract_query(body: &[u8]) -> Result<String, HttpResponse> {
    extract_query_request(body).map(|request| request.query)
}

pub(crate) fn is_trivial_scalar_query(body: &[u8]) -> bool {
    // Fast rejection: any trivial `SELECT 1 [AS alias]` body is short and must
    // contain `1` and `select` (case-insensitive) without `from`/`where`.
    if body.len() > 256 || !body.contains(&b'1') {
        return false;
    }
    if !body.windows(6).any(|w| w.eq_ignore_ascii_case(b"select")) {
        return false;
    }
    if body.windows(4).any(|w| w.eq_ignore_ascii_case(b"from")) {
        return false;
    }
    extract_query_request(body).is_ok_and(|request| {
        request.min_bookmark.is_none() && is_trivial_scalar_sql(&request.query)
    })
}

pub(crate) fn is_trivial_scalar_sql(sql: &str) -> bool {
    let normalized = sql.trim().trim_end_matches(';').trim();
    let mut tokens = normalized.split_ascii_whitespace();
    let (Some(select), Some(one)) = (tokens.next(), tokens.next()) else {
        return false;
    };
    if !select.eq_ignore_ascii_case("select") || one != "1" {
        return false;
    }
    match (tokens.next(), tokens.next(), tokens.next()) {
        (None, None, None) => true,
        (Some(as_token), Some(alias), None) => {
            as_token.eq_ignore_ascii_case("as") && !alias.is_empty()
        }
        _ => false,
    }
}

pub(crate) fn extract_query_request(body: &[u8]) -> Result<ParsedQueryRequest, HttpResponse> {
    let raw = parse_query_request_body(body)?;
    Ok(ParsedQueryRequest {
        query: raw.query,
        entity_types: raw.entity_types,
        capabilities: raw.capabilities,
        commit_policy: raw.commit_policy,
        params: raw.params,
        operation_id: raw.operation_id,
        operation_created_at_ms: raw.operation_created_at_ms,
        allow_partial_regions: raw.allow_partial_regions.unwrap_or(false),
        range_trace: raw.range_trace.unwrap_or(false),
        min_bookmark: raw.min_bookmark,
        bookmark_wait_timeout_ms: raw.bookmark_wait_timeout_ms,
        causal_fallback: raw.causal_fallback,
    })
}

/// Extract a query request from `body`, merging additive HTTP headers and URL
/// query parameters using strict fail-closed validation on every present source.
///
/// Precedence for fields accepted in multiple positions:
/// `JSON body > HTTP header > URL query parameter > default (None / false)`.
pub(crate) fn extract_query_request_with_http_context(
    body: &[u8],
    headers: &BTreeMap<String, String>,
    query_params: &BTreeMap<String, String>,
) -> Result<ParsedQueryRequest, HttpResponse> {
    let raw = parse_query_request_body(body)?;

    // Always validate every present header and query parameter before applying
    // precedence so malformed transport inputs never silently pass through.
    let header_operation_id = parse_header_token(
        headers,
        "x-reddb-operation-id",
        MAX_QUERY_OPERATION_ID_BYTES,
        "INVALID_OPERATION_ID",
        "X-RedDB-Operation-Id",
    )?;
    let header_allow_partial = parse_header_bool(
        headers,
        "x-reddb-allow-partial-regions",
        "INVALID_ALLOW_PARTIAL_REGIONS",
        "X-RedDB-Allow-Partial-Regions",
    )?;
    let header_range_trace = parse_header_bool(
        headers,
        "x-reddb-range-trace",
        "INVALID_RANGE_TRACE",
        "X-RedDB-Range-Trace",
    )?;
    let header_min_bookmark = parse_header_token(
        headers,
        "x-reddb-min-bookmark",
        MAX_QUERY_MIN_BOOKMARK_BYTES,
        "INVALID_MIN_BOOKMARK",
        "X-RedDB-Min-Bookmark",
    )?;
    let query_range_trace = parse_query_bool(query_params, "range_trace", "INVALID_RANGE_TRACE")?;

    Ok(ParsedQueryRequest {
        query: raw.query,
        entity_types: raw.entity_types,
        capabilities: raw.capabilities,
        commit_policy: raw.commit_policy,
        params: raw.params,
        operation_id: raw.operation_id.or(header_operation_id),
        operation_created_at_ms: raw.operation_created_at_ms,
        allow_partial_regions: raw
            .allow_partial_regions
            .or(header_allow_partial)
            .unwrap_or(false),
        range_trace: raw
            .range_trace
            .or(header_range_trace)
            .or(query_range_trace)
            .unwrap_or(false),
        min_bookmark: raw.min_bookmark.or(header_min_bookmark),
        bookmark_wait_timeout_ms: raw.bookmark_wait_timeout_ms,
        causal_fallback: raw.causal_fallback,
    })
}

fn parse_query_request_body(body: &[u8]) -> Result<RawBodyQueryRequest, HttpResponse> {
    let text =
        std::str::from_utf8(body).map_err(|_| json_error(400, "request body must be UTF-8"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(json_error(400, "missing query body"));
    }

    if trimmed.starts_with('{') {
        let parsed = parse_json(trimmed)
            .map_err(|err| json_error(400, format!("invalid JSON body: {err}")))?;
        let json = JsonValue::from(parsed);
        if let Some(query) = json.get("query").and_then(JsonValue::as_str) {
            if query.trim().is_empty() {
                return Err(json_error(400, "query field cannot be empty"));
            }

            let (entity_types, capabilities) =
                crate::application::query_payload::parse_json_search_selection(&json)
                    .map_err(|err| json_error(400, err.to_string()))?;
            let commit_policy = parse_commit_policy_field(&json)?;
            let params = parse_params_field(&json)?;
            let operation_id = parse_bounded_string_field(
                &json,
                "operation_id",
                MAX_QUERY_OPERATION_ID_BYTES,
                "INVALID_OPERATION_ID",
            )?;
            let operation_created_at_ms = parse_optional_u64_field(
                &json,
                "operation_created_at_ms",
                "INVALID_OPERATION_CREATED_AT_MS",
            )?;
            let allow_partial_regions = parse_optional_bool_field(
                &json,
                "allow_partial_regions",
                "INVALID_ALLOW_PARTIAL_REGIONS",
            )?;
            let range_trace =
                parse_optional_bool_field(&json, "range_trace", "INVALID_RANGE_TRACE")?;
            let min_bookmark = parse_bounded_string_field(
                &json,
                "min_bookmark",
                MAX_QUERY_MIN_BOOKMARK_BYTES,
                "INVALID_MIN_BOOKMARK",
            )?;
            let bookmark_wait_timeout_ms = parse_optional_u64_field(
                &json,
                "bookmark_wait_timeout_ms",
                "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            )?
            .map(|timeout_ms| timeout_ms.min(MAX_BOOKMARK_WAIT_TIMEOUT_MS));
            let causal_fallback = parse_causal_fallback_field(&json)?;

            return Ok(RawBodyQueryRequest {
                query: query.to_string(),
                entity_types,
                capabilities,
                commit_policy,
                params,
                operation_id,
                operation_created_at_ms,
                allow_partial_regions,
                range_trace,
                min_bookmark,
                bookmark_wait_timeout_ms,
                causal_fallback,
            });
        }
        return Err(json_error(
            400,
            "JSON body must contain a string field named 'query'",
        ));
    }

    Ok(RawBodyQueryRequest {
        query: trimmed.to_string(),
        entity_types: None,
        capabilities: None,
        commit_policy: None,
        params: None,
        operation_id: None,
        operation_created_at_ms: None,
        allow_partial_regions: None,
        range_trace: None,
        min_bookmark: None,
        bookmark_wait_timeout_ms: None,
        causal_fallback: None,
    })
}

fn validate_bounded_token(
    raw: &str,
    max_bytes: usize,
    code: &'static str,
    label: &str,
) -> Result<String, HttpResponse> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(json_error_code(
            400,
            code,
            format!("'{label}' cannot be empty"),
        ));
    }
    if trimmed.len() > max_bytes {
        return Err(json_error_code(
            400,
            code,
            format!("'{label}' exceeds maximum length of {max_bytes} bytes"),
        ));
    }
    if trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err(json_error_code(
            400,
            code,
            format!("'{label}' must not contain control characters"),
        ));
    }
    Ok(trimmed.to_string())
}

fn parse_bounded_string_field(
    json: &JsonValue,
    field: &str,
    max_bytes: usize,
    code: &'static str,
) -> Result<Option<String>, HttpResponse> {
    match json.get(field) {
        None => Ok(None),
        Some(JsonValue::String(raw)) => {
            validate_bounded_token(raw, max_bytes, code, field).map(Some)
        }
        Some(_) => Err(json_error_code(
            400,
            code,
            format!("'{field}' must be a string"),
        )),
    }
}

fn parse_optional_bool_field(
    json: &JsonValue,
    field: &str,
    code: &'static str,
) -> Result<Option<bool>, HttpResponse> {
    match json.get(field) {
        None => Ok(None),
        Some(JsonValue::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(json_error_code(
            400,
            code,
            format!("'{field}' must be a boolean"),
        )),
    }
}

fn parse_optional_u64_field(
    json: &JsonValue,
    field: &str,
    code: &'static str,
) -> Result<Option<u64>, HttpResponse> {
    match json.get(field) {
        None => Ok(None),
        Some(JsonValue::Integer(value)) => u64::try_from(*value).map(Some).map_err(|_| {
            json_error_code(
                400,
                code,
                format!("'{field}' must be a non-negative integer"),
            )
        }),
        Some(JsonValue::Decimal(raw)) => raw.parse::<u64>().map(Some).map_err(|_| {
            json_error_code(
                400,
                code,
                format!("'{field}' must be an unsigned 64-bit integer"),
            )
        }),
        Some(_) => Err(json_error_code(
            400,
            code,
            format!("'{field}' must be a non-negative integer"),
        )),
    }
}

fn parse_causal_fallback_field(json: &JsonValue) -> Result<Option<String>, HttpResponse> {
    match json.get("causal_fallback") {
        None => Ok(None),
        Some(JsonValue::String(value)) => match value.as_str() {
            "wait_then_forward" | "fail_closed" => Ok(Some(value.clone())),
            _ => Err(json_error_code(
                400,
                "INVALID_CAUSAL_FALLBACK",
                format!(
                    "invalid causal_fallback value '{value}'; \
                     expected 'wait_then_forward' or 'fail_closed'"
                ),
            )),
        },
        Some(_) => Err(json_error_code(
            400,
            "INVALID_CAUSAL_FALLBACK",
            "'causal_fallback' must be a string",
        )),
    }
}

fn lookup_header<'a>(headers: &'a BTreeMap<String, String>, lower_name: &str) -> Option<&'a str> {
    headers
        .get(lower_name)
        .or_else(|| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(lower_name))
                .map(|(_, value)| value)
        })
        .map(String::as_str)
}

fn parse_header_token(
    headers: &BTreeMap<String, String>,
    lower_name: &str,
    max_bytes: usize,
    code: &'static str,
    display_name: &str,
) -> Result<Option<String>, HttpResponse> {
    let Some(raw) = lookup_header(headers, lower_name) else {
        return Ok(None);
    };
    validate_bounded_token(raw, max_bytes, code, display_name).map(Some)
}

fn parse_strict_http_bool(
    raw: &str,
    code: &'static str,
    label: &str,
) -> Result<bool, HttpResponse> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("true") || trimmed == "1" {
        Ok(true)
    } else if trimmed.eq_ignore_ascii_case("false") || trimmed == "0" {
        Ok(false)
    } else {
        Err(json_error_code(
            400,
            code,
            format!("'{label}' must be a boolean ('true' or 'false')"),
        ))
    }
}

fn parse_header_bool(
    headers: &BTreeMap<String, String>,
    lower_name: &str,
    code: &'static str,
    display_name: &str,
) -> Result<Option<bool>, HttpResponse> {
    let Some(raw) = lookup_header(headers, lower_name) else {
        return Ok(None);
    };
    parse_strict_http_bool(raw, code, display_name).map(Some)
}

fn parse_query_bool(
    query_params: &BTreeMap<String, String>,
    name: &str,
    code: &'static str,
) -> Result<Option<bool>, HttpResponse> {
    let Some(raw) = query_params.get(name) else {
        return Ok(None);
    };
    parse_strict_http_bool(raw, code, name).map(Some)
}

fn parse_commit_policy_field(
    json: &JsonValue,
) -> Result<Option<crate::replication::CommitPolicy>, HttpResponse> {
    match json.get("commit_policy") {
        None => Ok(None),
        Some(JsonValue::String(value)) => crate::replication::CommitPolicy::parse_strict(value)
            .map(Some)
            .ok_or_else(|| {
                json_error_code(
                    400,
                    "INVALID_COMMIT_POLICY",
                    format!("invalid commit_policy value '{value}'"),
                )
            }),
        Some(_) => Err(json_error_code(
            400,
            "INVALID_COMMIT_POLICY",
            "'commit_policy' must be a string",
        )),
    }
}

/// Parse the optional `params` JSON array on a query request body.
/// JSON transports decode into the Request module's transport-neutral
/// parameter vocabulary before execution.
fn parse_params_field(
    json: &JsonValue,
) -> Result<Option<Vec<crate::runtime::query_request::ParamValue>>, HttpResponse> {
    match json.get("params") {
        None => Ok(None),
        Some(JsonValue::Array(items)) => items
            .iter()
            .map(crate::runtime::query_request::ParamValue::decode_json)
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
            .map_err(|message| json_error_code(400, "INVALID_PARAMS", message)),
        Some(_) => Err(json_error_code(
            400,
            "INVALID_PARAMS",
            "'params' must be a JSON array",
        )),
    }
}

pub(crate) fn parse_json_body(body: &[u8]) -> Result<JsonValue, HttpResponse> {
    let text =
        std::str::from_utf8(body).map_err(|_| json_error(400, "request body must be UTF-8"))?;
    let parsed =
        parse_json(text).map_err(|err| json_error(400, format!("invalid JSON body: {err}")))?;
    Ok(JsonValue::from(parsed))
}

pub(crate) fn parse_json_body_allow_empty(body: &[u8]) -> Result<JsonValue, HttpResponse> {
    if body.is_empty() {
        return Ok(JsonValue::Object(Map::new()));
    }
    parse_json_body(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_reserve_classifier_accepts_only_trivial_scalar_queries() {
        for sql in ["SELECT 1", " select 1; ", "SELECT 1 AS health"] {
            assert!(is_trivial_scalar_sql(sql), "{sql}");
        }
        for sql in [
            "SELECT 1 FROM users",
            "SELECT pg_sleep(1)",
            "SELECT 1; DELETE FROM users",
            "WITH value AS (SELECT 1) SELECT * FROM value",
        ] {
            assert!(!is_trivial_scalar_sql(sql), "{sql}");
        }
        assert!(is_trivial_scalar_query(br#"{"query":"SELECT 1"}"#));
        assert!(!is_trivial_scalar_query(
            br#"{"query":"SELECT 1","min_bookmark":"rbm2:1"}"#
        ));
        assert!(!is_trivial_scalar_query(
            br#"{"query":"SELECT * FROM users"}"#
        ));
    }

    fn expect_parsed(
        res: Result<ParsedQueryRequest, HttpResponse>,
        label: &str,
    ) -> ParsedQueryRequest {
        match res {
            Ok(parsed) => parsed,
            Err(resp) => panic!(
                "{label}: unexpected HTTP {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            ),
        }
    }

    #[test]
    fn extract_query_request_defaults_additive_fields_for_json_and_raw_sql() {
        for body in [
            br#"{"query":"SELECT 1"}"#.as_slice(),
            b"SELECT 1".as_slice(),
        ] {
            let parsed = expect_parsed(extract_query_request(body), "default query parses");
            assert_eq!(parsed.query, "SELECT 1");
            assert_eq!(parsed.operation_id, None);
            assert_eq!(parsed.operation_created_at_ms, None);
            assert!(!parsed.allow_partial_regions);
            assert!(!parsed.range_trace);
            assert_eq!(parsed.min_bookmark, None);
            assert_eq!(parsed.bookmark_wait_timeout_ms, None);
            assert_eq!(parsed.causal_fallback, None);
        }
    }

    #[test]
    fn extract_query_request_parses_all_additive_json_fields_and_clamps_timeout() {
        let body = br#"{
            "query": "SELECT * FROM orders",
            "operation_id": "op-123",
            "operation_created_at_ms": 1700000000000,
            "allow_partial_regions": true,
            "range_trace": true,
            "min_bookmark": "rbm2:v1:abc",
            "bookmark_wait_timeout_ms": 999999,
            "causal_fallback": "wait_then_forward"
        }"#;
        let parsed = expect_parsed(extract_query_request(body), "valid additive JSON parses");
        assert_eq!(parsed.operation_id.as_deref(), Some("op-123"));
        assert_eq!(parsed.operation_created_at_ms, Some(1_700_000_000_000));
        assert!(parsed.allow_partial_regions);
        assert!(parsed.range_trace);
        assert_eq!(parsed.min_bookmark.as_deref(), Some("rbm2:v1:abc"));
        assert_eq!(
            parsed.bookmark_wait_timeout_ms,
            Some(MAX_BOOKMARK_WAIT_TIMEOUT_MS)
        );
        assert_eq!(parsed.causal_fallback.as_deref(), Some("wait_then_forward"));

        // Exact boundary, zero, large u64::MAX, and fail_closed variant.
        for (raw_timeout, expected) in [
            ("0", 0_u64),
            ("15000", 15_000_u64),
            ("30000", 30_000_u64),
            ("30001", 30_000_u64),
            ("18446744073709551615", 30_000_u64),
        ] {
            let payload = format!(
                "{{\"query\":\"SELECT 1\",\"bookmark_wait_timeout_ms\":{raw_timeout},\
                 \"causal_fallback\":\"fail_closed\"}}"
            );
            let req = expect_parsed(extract_query_request(payload.as_bytes()), "valid timeout");
            assert_eq!(
                req.bookmark_wait_timeout_ms,
                Some(expected),
                "{raw_timeout}"
            );
            assert_eq!(req.causal_fallback.as_deref(), Some("fail_closed"));
        }
    }

    #[test]
    fn extract_query_request_with_http_context_parses_headers_query_and_precedence() {
        let mut headers = BTreeMap::new();
        headers.insert("X-RedDB-Operation-Id".to_string(), "hdr-op-1".to_string());
        headers.insert(
            "X-RedDB-Allow-Partial-Regions".to_string(),
            "true".to_string(),
        );
        headers.insert("X-RedDB-Range-Trace".to_string(), "true".to_string());
        headers.insert(
            "X-RedDB-Min-Bookmark".to_string(),
            "rbm2:header".to_string(),
        );
        let empty_query = BTreeMap::new();

        // Headers populate fields for both JSON and raw SQL bodies.
        for body in [
            br#"{"query":"SELECT 1"}"#.as_slice(),
            b"SELECT 1".as_slice(),
        ] {
            let req = expect_parsed(
                extract_query_request_with_http_context(body, &headers, &empty_query),
                "headers apply cleanly",
            );
            assert_eq!(req.operation_id.as_deref(), Some("hdr-op-1"));
            assert!(req.allow_partial_regions);
            assert!(req.range_trace);
            assert_eq!(req.min_bookmark.as_deref(), Some("rbm2:header"));
        }

        // Query ?range_trace=true activates opt-in trace when body and headers omit it.
        let mut query_params = BTreeMap::new();
        query_params.insert("range_trace".to_string(), "true".to_string());
        let from_query = expect_parsed(
            extract_query_request_with_http_context(
                br#"{"query":"SELECT 1"}"#,
                &BTreeMap::new(),
                &query_params,
            ),
            "query range_trace parses",
        );
        assert!(from_query.range_trace);

        // Header overrides query parameter when body omits range_trace.
        let mut header_false = BTreeMap::new();
        header_false.insert("x-reddb-range-trace".to_string(), "false".to_string());
        let header_wins = expect_parsed(
            extract_query_request_with_http_context(
                br#"{"query":"SELECT 1"}"#,
                &header_false,
                &query_params,
            ),
            "header overrides query",
        );
        assert!(!header_wins.range_trace);

        // Explicit JSON body values override HTTP headers and query parameters.
        let body_override = br#"{
            "query": "SELECT 1",
            "operation_id": "body-op",
            "allow_partial_regions": false,
            "range_trace": false,
            "min_bookmark": "rbm2:body"
        }"#;
        let body_wins = expect_parsed(
            extract_query_request_with_http_context(body_override, &headers, &query_params),
            "body overrides headers and query",
        );
        assert_eq!(body_wins.operation_id.as_deref(), Some("body-op"));
        assert!(!body_wins.allow_partial_regions);
        assert!(!body_wins.range_trace);
        assert_eq!(body_wins.min_bookmark.as_deref(), Some("rbm2:body"));
    }

    #[test]
    fn extract_query_request_rejects_invalid_additive_inputs_fail_closed() {
        let overlong_op_id = "x".repeat(MAX_QUERY_OPERATION_ID_BYTES + 1);
        let overlong_bookmark = "b".repeat(MAX_QUERY_MIN_BOOKMARK_BYTES + 1);

        let invalid_bodies = [
            r#"{"query":"SELECT 1","operation_id":""}"#.to_string(),
            r#"{"query":"SELECT 1","operation_id":"   "}"#.to_string(),
            r#"{"query":"SELECT 1","operation_id":"op\nid"}"#.to_string(),
            format!(r#"{{"query":"SELECT 1","operation_id":"{overlong_op_id}"}}"#),
            r#"{"query":"SELECT 1","operation_id":123}"#.to_string(),
            r#"{"query":"SELECT 1","operation_id":null}"#.to_string(),
            r#"{"query":"SELECT 1","operation_created_at_ms":-1}"#.to_string(),
            r#"{"query":"SELECT 1","operation_created_at_ms":1.5}"#.to_string(),
            r#"{"query":"SELECT 1","operation_created_at_ms":"100"}"#.to_string(),
            r#"{"query":"SELECT 1","operation_created_at_ms":true}"#.to_string(),
            r#"{"query":"SELECT 1","operation_created_at_ms":99999999999999999999999999}"#
                .to_string(),
            r#"{"query":"SELECT 1","allow_partial_regions":"true"}"#.to_string(),
            r#"{"query":"SELECT 1","allow_partial_regions":1}"#.to_string(),
            r#"{"query":"SELECT 1","allow_partial_regions":null}"#.to_string(),
            r#"{"query":"SELECT 1","range_trace":"true"}"#.to_string(),
            r#"{"query":"SELECT 1","range_trace":1}"#.to_string(),
            r#"{"query":"SELECT 1","range_trace":null}"#.to_string(),
            r#"{"query":"SELECT 1","min_bookmark":""}"#.to_string(),
            r#"{"query":"SELECT 1","min_bookmark":"  "}"#.to_string(),
            r#"{"query":"SELECT 1","min_bookmark":"rbm2\r\ninject"}"#.to_string(),
            format!(r#"{{"query":"SELECT 1","min_bookmark":"{overlong_bookmark}"}}"#),
            r#"{"query":"SELECT 1","min_bookmark":42}"#.to_string(),
            r#"{"query":"SELECT 1","bookmark_wait_timeout_ms":-5}"#.to_string(),
            r#"{"query":"SELECT 1","bookmark_wait_timeout_ms":12.5}"#.to_string(),
            r#"{"query":"SELECT 1","bookmark_wait_timeout_ms":"500"}"#.to_string(),
            r#"{"query":"SELECT 1","bookmark_wait_timeout_ms":99999999999999999999999999}"#
                .to_string(),
            r#"{"query":"SELECT 1","causal_fallback":"ignore"}"#.to_string(),
            r#"{"query":"SELECT 1","causal_fallback":""}"#.to_string(),
            r#"{"query":"SELECT 1","causal_fallback":"WAIT_THEN_FORWARD"}"#.to_string(),
            r#"{"query":"SELECT 1","causal_fallback":true}"#.to_string(),
        ];

        for body in invalid_bodies {
            let err = extract_query_request(body.as_bytes())
                .expect_err(&format!("expected 400 for body: {body}"));
            assert_eq!(err.status, 400, "body: {body}");
        }

        // Invalid headers and query parameters fail closed even when body provides valid fields.
        let valid_body = br#"{"query":"SELECT 1","operation_id":"ok","range_trace":false}"#;
        let bad_header_cases = [
            ("x-reddb-operation-id", "   "),
            ("x-reddb-allow-partial-regions", "maybe"),
            ("x-reddb-range-trace", "yes"),
            ("x-reddb-min-bookmark", ""),
        ];
        for (name, val) in bad_header_cases {
            let mut headers = BTreeMap::new();
            headers.insert(name.to_string(), val.to_string());
            let err =
                extract_query_request_with_http_context(valid_body, &headers, &BTreeMap::new())
                    .expect_err(&format!("expected 400 for header {name}={val}"));
            assert_eq!(err.status, 400, "header {name}={val}");
        }

        let mut bad_query = BTreeMap::new();
        bad_query.insert("range_trace".to_string(), "definitely".to_string());
        let err = extract_query_request_with_http_context(valid_body, &BTreeMap::new(), &bad_query)
            .expect_err("expected 400 for invalid ?range_trace");
        assert_eq!(err.status, 400);
    }
}
