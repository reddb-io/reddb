use crate::application::ports::RuntimeEntityPort;
use crate::json::{parse_json, Map, Value as JsonValue};
use crate::runtime::ai::provider_capabilities::Modalities;
use crate::runtime::ai::transport::{AiHttpRequest, AiTransport};
use crate::runtime::RedDBRuntime;
use crate::{RedDBError, RedDBResult};
use std::io::BufRead;
use std::time::Duration;

fn build_http_agent(read_timeout_secs: u64) -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(10)))
        .timeout_send_request(Some(Duration::from_secs(30)))
        .timeout_recv_response(Some(Duration::from_secs(read_timeout_secs)))
        .timeout_recv_body(Some(Duration::from_secs(read_timeout_secs)))
        .http_status_as_error(false)
        .max_redirects(0)
        .build()
        .into()
}

fn http_post_json(
    url: &str,
    api_key: &str,
    extra_headers: &[(&str, &str)],
    payload: String,
    read_timeout_secs: u64,
) -> Result<(u16, String), String> {
    let mut req = build_http_agent(read_timeout_secs)
        .post(url)
        .header("Content-Type", "application/json")
        .header("Accept", "application/json");
    for &(k, v) in extra_headers {
        req = req.header(k, v);
    }
    let key = api_key.trim();
    if !key.is_empty() {
        req = req.header("Authorization", &format!("Bearer {key}"));
    }
    let mut resp = req.send(payload).map_err(|e| format!("{e}"))?;
    let status = resp.status().as_u16();
    let body = resp
        .body_mut()
        .read_to_string()
        .map_err(|e| format!("failed to read response body: {e}"))?;
    Ok((status, body))
}

fn check_openai_status(
    status: u16,
    body: &str,
    label: &str,
    raw_fallback: bool,
) -> RedDBResult<()> {
    if !(200..300).contains(&status) {
        let msg = openai_error_message(body).unwrap_or_else(|| {
            if raw_fallback && !body.trim().is_empty() {
                body.to_string()
            } else {
                label.to_string()
            }
        });
        crate::bail!(Query, "{label} (status {status}): {msg}");
    }
    Ok(())
}

fn post_checked(
    url: &str,
    api_key: &str,
    extra: &[(&str, &str)],
    payload: String,
    timeout: u64,
    spec: (&str, &str, bool),
) -> RedDBResult<String> {
    let (transport_label, failure_label, raw_fallback) = spec;
    let (status, body) = http_post_json(url, api_key, extra, payload, timeout)
        .map_err(|err| crate::err!(Query, "{transport_label} transport error: {err}"))?;
    check_openai_status(status, &body, failure_label, raw_fallback)?;
    Ok(body)
}

fn qerr<T>(opt: Option<T>, msg: &str) -> RedDBResult<T> {
    opt.ok_or_else(|| RedDBError::query(msg))
}

fn require_non_empty(val: &str, msg: &str) -> RedDBResult<()> {
    crate::bail_if!(val.trim().is_empty(), RedDBError::query(msg));
    Ok(())
}

async fn send_async_json(
    transport: &AiTransport,
    provider: &'static str,
    model: Option<&str>,
    url: String,
    headers: &[(&str, &str)],
    payload: String,
) -> RedDBResult<String> {
    let mut req = AiHttpRequest::post_json(provider, url, payload);
    if let Some(m) = model {
        req = req.model(m.to_string());
    }
    for &(k, v) in headers {
        req = req.header(k, v.to_string());
    }
    transport
        .request(req)
        .await
        .map(|r| r.body)
        .map_err(RedDBError::query)
}

async fn send_openai_async(
    t: &AiTransport,
    m: &str,
    url: String,
    key: &str,
    body: String,
) -> RedDBResult<String> {
    let auth = format!("Bearer {key}");
    send_async_json(t, "openai", Some(m), url, &[("authorization", &auth)], body).await
}

async fn send_anthropic_async(
    t: &AiTransport,
    m: &str,
    url: String,
    key: &str,
    ver: &str,
    body: String,
) -> RedDBResult<String> {
    send_async_json(
        t,
        "anthropic",
        Some(m),
        url,
        &[("x-api-key", key), ("anthropic-version", ver)],
        body,
    )
    .await
}

pub const DEFAULT_OPENAI_EMBEDDING_MODEL: &str = "text-embedding-3-small";
pub const DEFAULT_OPENAI_API_BASE: &str = "https://api.openai.com/v1";
pub const DEFAULT_OPENAI_PROMPT_MODEL: &str = "gpt-4.1-mini";
pub const DEFAULT_ANTHROPIC_PROMPT_MODEL: &str = "claude-3-5-haiku-latest";
pub const DEFAULT_ANTHROPIC_API_BASE: &str = "https://api.anthropic.com/v1";
pub const DEFAULT_ANTHROPIC_VERSION: &str = "2023-06-01";

#[derive(Debug, Clone)]
pub struct OpenAiEmbeddingRequest {
    pub api_key: String,
    pub model: String,
    pub inputs: Vec<String>,
    pub dimensions: Option<usize>,
    pub api_base: String,
}

#[derive(Debug, Clone)]
pub struct OpenAiEmbeddingResponse {
    pub provider: &'static str,
    pub model: String,
    pub embeddings: Vec<Vec<f32>>,
    pub prompt_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct OpenAiPromptRequest {
    pub api_key: String,
    pub model: String,
    pub prompt: String,
    pub temperature: Option<f32>,
    pub seed: Option<u64>,
    pub max_output_tokens: Option<usize>,
    pub api_base: String,
    pub stream: bool,
}

#[derive(Debug, Clone)]
pub struct AnthropicPromptRequest {
    pub api_key: String,
    pub model: String,
    pub prompt: String,
    pub temperature: Option<f32>,
    pub max_output_tokens: Option<usize>,
    pub api_base: String,
    pub anthropic_version: String,
}

#[derive(Debug, Clone)]
pub struct AiPromptResponse {
    pub provider: &'static str,
    pub model: String,
    pub output_text: String,
    pub output_chunks: Option<Vec<String>>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub stop_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AiChatMessage {
    System(String),
    User(String),
    Assistant {
        content: Option<String>,
        tool_calls: Vec<AiToolCall>,
    },
    ToolResult {
        call_id: String,
        name: String,
        content: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct AiToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: JsonValue,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AiToolCall {
    pub id: String,
    pub name: String,
    pub arguments: JsonValue,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AiChatRequest {
    pub messages: Vec<AiChatMessage>,
    pub tools: Vec<AiToolDefinition>,
    pub temperature: Option<f32>,
    pub seed: Option<u64>,
    pub max_output_tokens: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AiChatResponse {
    pub provider: &'static str,
    pub model: String,
    pub output_text: Option<String>,
    pub tool_calls: Vec<AiToolCall>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub stop_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct OpenAiChatRequest {
    pub api_key: String,
    pub model: String,
    pub api_base: String,
    pub chat: AiChatRequest,
}

#[derive(Debug, Clone)]
pub struct AnthropicChatRequest {
    pub api_key: String,
    pub model: String,
    pub api_base: String,
    pub anthropic_version: String,
    pub chat: AiChatRequest,
}

fn prepare_openai_embeddings(r: &OpenAiEmbeddingRequest) -> RedDBResult<(String, String)> {
    require_non_empty(&r.model, "OpenAI embedding model cannot be empty")?;
    crate::bail_if!(
        r.inputs.is_empty(),
        RedDBError::query("at least one input is required for embeddings")
    );
    let url = format!("{}/embeddings", r.api_base.trim_end_matches('/'));
    Ok((
        url,
        build_openai_embedding_payload(&r.model, &r.inputs, r.dimensions),
    ))
}

fn prepare_openai_prompt(r: &OpenAiPromptRequest, stream: bool) -> RedDBResult<(String, String)> {
    require_non_empty(&r.model, "OpenAI prompt model cannot be empty")?;
    require_non_empty(&r.prompt, "prompt cannot be empty")?;
    let url = format!("{}/chat/completions", r.api_base.trim_end_matches('/'));
    let payload = build_openai_prompt_payload(
        &r.model,
        &r.prompt,
        r.temperature,
        r.seed,
        r.max_output_tokens,
        stream,
    );
    Ok((url, payload))
}

fn prepare_anthropic_prompt(r: &AnthropicPromptRequest) -> RedDBResult<(String, String)> {
    require_non_empty(&r.api_key, "Anthropic API key cannot be empty")?;
    require_non_empty(&r.model, "Anthropic model cannot be empty")?;
    require_non_empty(&r.prompt, "prompt cannot be empty")?;
    let url = format!("{}/messages", r.api_base.trim_end_matches('/'));
    Ok((
        url,
        build_anthropic_prompt_payload(&r.model, &r.prompt, r.temperature, r.max_output_tokens),
    ))
}

#[deprecated(
    since = "1.0.0",
    note = "use AiBatchClient::embed_batch for embeddings or openai_embeddings_async with AiTransport when token usage metadata is required"
)]
pub fn openai_embeddings(request: OpenAiEmbeddingRequest) -> RedDBResult<OpenAiEmbeddingResponse> {
    let (url, payload) = prepare_openai_embeddings(&request)?;
    let spec = ("OpenAI", "OpenAI embeddings request failed", false);
    let body = post_checked(&url, &request.api_key, &[], payload, 90, spec)?;
    parse_openai_embedding_response(&body)
}

#[deprecated(since = "1.0.0", note = "use openai_prompt_async with AiTransport")]
pub fn openai_prompt(request: OpenAiPromptRequest) -> RedDBResult<AiPromptResponse> {
    let (url, payload) = prepare_openai_prompt(&request, false)?;
    let spec = ("OpenAI", "OpenAI prompt request failed", false);
    let body = post_checked(&url, &request.api_key, &[], payload, 120, spec)?;
    parse_openai_prompt_response(&body, &request.model)
}

#[deprecated(since = "1.0.0", note = "use anthropic_prompt_async with AiTransport")]
pub fn anthropic_prompt(request: AnthropicPromptRequest) -> RedDBResult<AiPromptResponse> {
    let (url, payload) = prepare_anthropic_prompt(&request)?;
    let extra = [
        ("x-api-key", request.api_key.as_str()),
        ("anthropic-version", request.anthropic_version.as_str()),
    ];
    let spec = ("Anthropic", "Anthropic prompt request failed", false);
    let body = post_checked(&url, "", &extra, payload, 120, spec)?;
    parse_anthropic_prompt_response(&body, &request.model)
}

pub async fn openai_embeddings_async(
    transport: &AiTransport,
    request: OpenAiEmbeddingRequest,
) -> RedDBResult<OpenAiEmbeddingResponse> {
    let (url, payload) = prepare_openai_embeddings(&request)?;
    let key = request.api_key.trim();
    let auth = (!key.is_empty()).then(|| format!("Bearer {key}"));
    let hdrs: Vec<(&str, &str)> = auth
        .as_deref()
        .map(|v| ("authorization", v))
        .into_iter()
        .collect();
    let body = send_async_json(transport, "openai-compatible", None, url, &hdrs, payload).await?;
    parse_openai_embedding_response(&body)
}

pub async fn openai_prompt_async(
    transport: &AiTransport,
    request: OpenAiPromptRequest,
) -> RedDBResult<AiPromptResponse> {
    let (url, payload) = prepare_openai_prompt(&request, request.stream)?;
    let body = send_openai_async(transport, &request.model, url, &request.api_key, payload).await?;
    if request.stream {
        parse_openai_streaming_prompt_response(&body, &request.model)
    } else {
        parse_openai_prompt_response(&body, &request.model)
    }
}

pub async fn openai_chat_async(
    transport: &AiTransport,
    request: OpenAiChatRequest,
) -> RedDBResult<AiChatResponse> {
    validate_chat_request(&request.model, &request.chat)?;
    let url = format!(
        "{}/chat/completions",
        request.api_base.trim_end_matches('/')
    );
    let payload = build_openai_chat_payload(&request.model, &request.chat);
    let body = send_openai_async(transport, &request.model, url, &request.api_key, payload).await?;
    parse_openai_chat_response(&body, &request.model)
}

pub fn openai_prompt_streaming(
    request: OpenAiPromptRequest,
    mut on_chunk: impl FnMut(&str) -> RedDBResult<()>,
) -> RedDBResult<AiPromptResponse> {
    let (url, payload) = prepare_openai_prompt(&request, true)?;
    let mut req = build_http_agent(120)
        .post(&url)
        .header("content-type", "application/json")
        .header("accept", "text/event-stream");
    let key = request.api_key.trim();
    if !key.is_empty() {
        req = req.header("authorization", &format!("Bearer {key}"));
    }
    let mut resp = req
        .send(payload)
        .map_err(|e| crate::err!(Query, "OpenAI transport error: {e}"))?;
    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        let body = resp
            .body_mut()
            .read_to_string()
            .unwrap_or_else(|e| format!("failed to read response body: {e}"));
        check_openai_status(status, &body, "OpenAI prompt request failed", false)?;
    }
    let (mut state, mut reader, mut line) = (
        SsePromptState::new(request.model),
        std::io::BufReader::new(resp.body_mut().as_reader()),
        String::new(),
    );
    loop {
        line.clear();
        let read = reader
            .read_line(&mut line)
            .map_err(|e| crate::err!(Query, "failed to read OpenAI streaming response: {e}"))?;
        if read == 0 || state.feed_line(&line, &mut on_chunk)? {
            break;
        }
    }
    state.finish()
}

pub async fn anthropic_prompt_async(
    transport: &AiTransport,
    request: AnthropicPromptRequest,
) -> RedDBResult<AiPromptResponse> {
    let (url, payload) = prepare_anthropic_prompt(&request)?;
    let body = send_anthropic_async(
        transport,
        &request.model,
        url,
        &request.api_key,
        &request.anthropic_version,
        payload,
    )
    .await?;
    parse_anthropic_prompt_response(&body, &request.model)
}

pub async fn anthropic_chat_async(
    transport: &AiTransport,
    request: AnthropicChatRequest,
) -> RedDBResult<AiChatResponse> {
    require_non_empty(&request.api_key, "Anthropic API key cannot be empty")?;
    validate_chat_request(&request.model, &request.chat)?;
    let url = format!("{}/messages", request.api_base.trim_end_matches('/'));
    let payload = build_anthropic_chat_payload(&request.model, &request.chat);
    let body = send_anthropic_async(
        transport,
        &request.model,
        url,
        &request.api_key,
        &request.anthropic_version,
        payload,
    )
    .await?;
    parse_anthropic_chat_response(&body, &request.model)
}

pub(crate) fn build_embedding_payload(model: &str, inputs: &[String]) -> String {
    build_openai_embedding_payload(model, inputs, None)
}

pub(crate) fn parse_embedding_response(body: &str) -> Result<OpenAiEmbeddingResponse, String> {
    parse_openai_embedding_response(body).map_err(|e| e.to_string())
}

fn json_str<'a>(v: &'a JsonValue, k: &str) -> Option<&'a str> {
    v.get(k)?.as_str()
}

fn json_arr<'a>(v: &'a JsonValue, k: &str) -> Option<&'a [JsonValue]> {
    v.get(k)?.as_array()
}

fn json_u64(v: &JsonValue, k: &str) -> Option<u64> {
    v.get(k)?.as_i64().and_then(|n| u64::try_from(n).ok())
}

fn req_tool_str<'a>(v: &'a JsonValue, k: &str, provider: &str) -> RedDBResult<&'a str> {
    json_str(v, k).ok_or_else(|| crate::err!(Query, "{provider} tool call is missing `{k}`"))
}

fn insert_opt_num(map: &mut Map<String, JsonValue>, key: &str, value: Option<f64>) {
    if let Some(v) = value {
        map.insert(key.to_string(), JsonValue::Number(v));
    }
}

fn insert_openai_opts(
    map: &mut Map<String, JsonValue>,
    temperature: Option<f32>,
    seed: Option<u64>,
    max_tokens: Option<usize>,
) {
    insert_opt_num(map, "temperature", temperature.map(f64::from));
    insert_opt_num(map, "seed", seed.map(|s| s as f64));
    insert_opt_num(map, "max_tokens", max_tokens.map(|m| m as f64));
}

fn sum_tokens(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    a.zip(b).map(|(x, y)| x.saturating_add(y))
}

fn model_or(json: &JsonValue, fallback: &str) -> String {
    json_str(json, "model").unwrap_or(fallback).to_string()
}

fn extract_usage(json: &JsonValue, openai: bool) -> (Option<u64>, Option<u64>, Option<u64>) {
    let u = json.get("usage");
    let (ik, ok) = if openai {
        ("prompt_tokens", "completion_tokens")
    } else {
        ("input_tokens", "output_tokens")
    };
    let (p, c) = (
        u.and_then(|u| json_u64(u, ik)),
        u.and_then(|u| json_u64(u, ok)),
    );
    let t = openai
        .then(|| u.and_then(|u| json_u64(u, "total_tokens")))
        .flatten()
        .or_else(|| sum_tokens(p, c));
    (p, c, t)
}

fn parse_response_json(body: &str, label: &str) -> RedDBResult<JsonValue> {
    parse_json(body)
        .map(JsonValue::from)
        .map_err(|err| crate::err!(Query, "invalid {label} JSON response: {err}"))
}

fn build_openai_embedding_payload(
    model: &str,
    inputs: &[String],
    dimensions: Option<usize>,
) -> String {
    let input = if inputs.len() == 1 {
        JsonValue::String(inputs[0].clone())
    } else {
        JsonValue::Array(inputs.iter().cloned().map(JsonValue::String).collect())
    };
    let mut obj = crate::json_map!({ "model": model.to_string(), "input": input, "encoding_format": "float" });
    insert_opt_num(&mut obj, "dimensions", dimensions.map(|d| d as f64));
    JsonValue::Object(obj).to_string_compact()
}

fn openai_error_message(body: &str) -> Option<String> {
    let parsed = parse_json(body).ok().map(JsonValue::from)?;
    let trimmed = json_str(parsed.get("error")?, "message")?.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn validate_chat_request(model: &str, request: &AiChatRequest) -> RedDBResult<()> {
    require_non_empty(model, "chat model cannot be empty")?;
    crate::bail_if!(
        request.messages.is_empty(),
        RedDBError::query("chat requires at least one message")
    );
    for tool in &request.tools {
        require_non_empty(&tool.name, "chat tool name cannot be empty")?;
        crate::bail_if!(
            tool.input_schema.as_object().is_none(),
            Query,
            "chat tool `{}` input schema must be an object",
            tool.name
        );
    }
    Ok(())
}

fn build_openai_chat_payload(model: &str, req: &AiChatRequest) -> String {
    let messages = req
        .messages
        .iter()
        .map(|m| match m {
            AiChatMessage::System(c) => crate::json!({ "role": "system", "content": c.clone() }),
            AiChatMessage::User(c) => crate::json!({ "role": "user", "content": c.clone() }),
            AiChatMessage::Assistant { content, tool_calls } => {
                let text = content.as_ref().map_or(JsonValue::Null, |v| JsonValue::String(v.clone()));
                let mut item = crate::json_map!({ "role": "assistant", "content": text });
                if !tool_calls.is_empty() {
                    let calls = tool_calls
                        .iter()
                        .map(|c| {
                            let f = crate::json!({ "name": c.name.clone(), "arguments": c.arguments.to_string_compact() });
                            crate::json!({ "id": c.id.clone(), "type": "function", "function": f })
                        })
                        .collect();
                    item.insert("tool_calls".into(), JsonValue::Array(calls));
                }
                JsonValue::Object(item)
            }
            AiChatMessage::ToolResult { call_id, content, .. } => {
                crate::json!({ "role": "tool", "tool_call_id": call_id.clone(), "content": content.clone() })
            }
        })
        .collect();
    let mut obj =
        crate::json_map!({ "model": model.to_string(), "messages": JsonValue::Array(messages) });
    if !req.tools.is_empty() {
        let tools = req
            .tools
            .iter()
            .map(|t| {
                let f = crate::json!({ "name": t.name.clone(), "description": t.description.clone(), "parameters": t.input_schema.clone() });
                crate::json!({ "type": "function", "function": f })
            })
            .collect();
        obj.insert("tools".into(), JsonValue::Array(tools));
        obj.insert("tool_choice".into(), JsonValue::String("auto".into()));
    }
    insert_openai_opts(&mut obj, req.temperature, req.seed, req.max_output_tokens);
    JsonValue::Object(obj).to_string_compact()
}

fn build_anthropic_chat_payload(model: &str, req: &AiChatRequest) -> String {
    let mut obj = crate::json_map!({
        "model": model.to_string(),
        "max_tokens": req.max_output_tokens.unwrap_or(512) as f64,
    });
    let systems: Vec<&str> = req
        .messages
        .iter()
        .filter_map(|m| match m {
            AiChatMessage::System(c) => Some(c.as_str()),
            _ => None,
        })
        .collect();
    if !systems.is_empty() {
        obj.insert("system".into(), JsonValue::String(systems.join("\n\n")));
    }
    let messages = req
        .messages
        .iter()
        .filter_map(|m| match m {
            AiChatMessage::System(_) => None,
            AiChatMessage::User(c) => Some(crate::json!({ "role": "user", "content": c.clone() })),
            AiChatMessage::Assistant { content, tool_calls } => {
                let mut blocks = Vec::new();
                if let Some(t) = content.as_deref().filter(|v| !v.is_empty()) {
                    blocks.push(crate::json!({ "type": "text", "text": t.to_string() }));
                }
                for c in tool_calls {
                    blocks.push(crate::json!({ "type": "tool_use", "id": c.id.clone(), "name": c.name.clone(), "input": c.arguments.clone() }));
                }
                Some(crate::json!({ "role": "assistant", "content": JsonValue::Array(blocks) }))
            }
            AiChatMessage::ToolResult { call_id, content, .. } => {
                let blk = crate::json!({ "type": "tool_result", "tool_use_id": call_id.clone(), "content": content.clone() });
                Some(crate::json!({ "role": "user", "content": JsonValue::Array(vec![blk]) }))
            }
        })
        .collect();
    obj.insert("messages".into(), JsonValue::Array(messages));
    if !req.tools.is_empty() {
        let tools = req
            .tools
            .iter()
            .map(|t| crate::json!({ "name": t.name.clone(), "description": t.description.clone(), "input_schema": t.input_schema.clone() }))
            .collect();
        obj.insert("tools".into(), JsonValue::Array(tools));
    }
    insert_opt_num(&mut obj, "temperature", req.temperature.map(f64::from));
    JsonValue::Object(obj).to_string_compact()
}

fn build_openai_prompt_payload(
    model: &str,
    prompt: &str,
    temperature: Option<f32>,
    seed: Option<u64>,
    max_output_tokens: Option<usize>,
    stream: bool,
) -> String {
    let msg = crate::json!({ "role": "user", "content": prompt.to_string() });
    let mut obj =
        crate::json_map!({ "model": model.to_string(), "messages": JsonValue::Array(vec![msg]) });
    insert_openai_opts(&mut obj, temperature, seed, max_output_tokens);
    if stream {
        obj.insert("stream".into(), JsonValue::Bool(true));
        obj.insert(
            "stream_options".into(),
            crate::json!({ "include_usage": true }),
        );
    }
    JsonValue::Object(obj).to_string_compact()
}

fn build_anthropic_prompt_payload(
    model: &str,
    prompt: &str,
    temperature: Option<f32>,
    max_output_tokens: Option<usize>,
) -> String {
    let msg = crate::json!({ "role": "user", "content": prompt.to_string() });
    let mut obj = crate::json_map!({
        "model": model.to_string(),
        "max_tokens": max_output_tokens.unwrap_or(512) as f64,
        "messages": JsonValue::Array(vec![msg]),
    });
    insert_opt_num(&mut obj, "temperature", temperature.map(f64::from));
    JsonValue::Object(obj).to_string_compact()
}

fn extract_text_from_parts(parts: &[JsonValue]) -> Option<String> {
    let chunks: Vec<&str> = parts
        .iter()
        .filter_map(|p| p.as_str().or_else(|| json_str(p, "text")))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    (!chunks.is_empty()).then(|| chunks.join("\n\n"))
}

fn extract_openai_message_text(message: &JsonValue) -> Option<String> {
    let content = message.get("content")?;
    content
        .as_str()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .or_else(|| content.as_array().and_then(extract_text_from_parts))
}

fn finish_prompt_resp(
    json: &JsonValue,
    req_model: &str,
    output_text: String,
    stop_reason: Option<String>,
    openai: bool,
) -> AiPromptResponse {
    let (prompt_tokens, completion_tokens, total_tokens) = extract_usage(json, openai);
    AiPromptResponse {
        provider: if openai { "openai" } else { "anthropic" },
        model: model_or(json, req_model),
        output_text,
        output_chunks: None,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason,
    }
}

fn finish_chat_resp(
    json: &JsonValue,
    req_model: &str,
    output_text: Option<String>,
    tool_calls: Vec<AiToolCall>,
    stop_reason: Option<String>,
    openai: bool,
) -> RedDBResult<AiChatResponse> {
    let (prov, lbl) = if openai {
        ("openai", "OpenAI")
    } else {
        ("anthropic", "Anthropic")
    };
    crate::bail_if!(
        output_text.is_none() && tool_calls.is_empty(),
        Query,
        "{lbl} chat response contains neither text nor tool calls"
    );
    let (prompt_tokens, completion_tokens, total_tokens) = extract_usage(json, openai);
    Ok(AiChatResponse {
        provider: prov,
        model: model_or(json, req_model),
        output_text,
        tool_calls,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason,
    })
}

fn parse_openai_prompt_response(body: &str, req_model: &str) -> RedDBResult<AiPromptResponse> {
    let json = parse_response_json(body, "OpenAI prompt")?;
    let choices = qerr(
        json_arr(&json, "choices"),
        "OpenAI prompt response missing 'choices' array",
    )?;
    let choice = qerr(
        choices.first(),
        "OpenAI prompt response contains no choices",
    )?;
    let text = qerr(
        choice.get("message").and_then(extract_openai_message_text),
        "OpenAI prompt response missing text content",
    )?;
    let stop = json_str(choice, "finish_reason").map(str::to_string);
    Ok(finish_prompt_resp(&json, req_model, text, stop, true))
}

struct SsePromptState {
    model: String,
    chunks: Vec<String>,
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    total_tokens: Option<u64>,
    stop_reason: Option<String>,
}

impl SsePromptState {
    fn new(model: impl Into<String>) -> Self {
        Self {
            model: model.into(),
            chunks: Vec::new(),
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            stop_reason: None,
        }
    }

    fn feed_line(
        &mut self,
        line: &str,
        on_chunk: &mut impl FnMut(&str) -> RedDBResult<()>,
    ) -> RedDBResult<bool> {
        let Some(data) = line
            .trim()
            .strip_prefix("data:")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(false);
        };
        if data == "[DONE]" {
            return Ok(true);
        }
        let json = parse_response_json(data, "OpenAI streaming prompt")?;
        if let Some(v) = json_str(&json, "model") {
            self.model = v.to_string();
        }
        if let Some(u) = json.get("usage") {
            self.prompt_tokens = json_u64(u, "prompt_tokens").or(self.prompt_tokens);
            self.completion_tokens = json_u64(u, "completion_tokens").or(self.completion_tokens);
            self.total_tokens = json_u64(u, "total_tokens").or(self.total_tokens);
        }
        let Some(choice) = json_arr(&json, "choices").and_then(|c| c.first()) else {
            return Ok(false);
        };
        if let Some(reason) = json_str(choice, "finish_reason") {
            self.stop_reason = Some(reason.to_string());
        }
        if let Some(text) = choice
            .get("delta")
            .and_then(|d| json_str(d, "content"))
            .filter(|t| !t.is_empty())
        {
            on_chunk(text)?;
            self.chunks.push(text.to_string());
        }
        Ok(false)
    }

    fn finish(self) -> RedDBResult<AiPromptResponse> {
        crate::bail_if!(
            self.chunks.is_empty(),
            RedDBError::query("OpenAI streaming prompt response missing text content")
        );
        let output_text = self.chunks.concat();
        Ok(AiPromptResponse {
            provider: "openai",
            model: self.model,
            output_text,
            output_chunks: Some(self.chunks),
            prompt_tokens: self.prompt_tokens,
            completion_tokens: self.completion_tokens,
            total_tokens: self
                .total_tokens
                .or_else(|| sum_tokens(self.prompt_tokens, self.completion_tokens)),
            stop_reason: self.stop_reason,
        })
    }
}

fn parse_openai_streaming_prompt_response(
    body: &str,
    requested_model: &str,
) -> RedDBResult<AiPromptResponse> {
    let mut state = SsePromptState::new(requested_model);
    for line in body.lines() {
        if state.feed_line(line, &mut |_| Ok(()))? {
            break;
        }
    }
    state.finish()
}

fn parse_anthropic_prompt_response(body: &str, req_model: &str) -> RedDBResult<AiPromptResponse> {
    let json = parse_response_json(body, "Anthropic prompt")?;
    let parts = qerr(
        json_arr(&json, "content"),
        "Anthropic prompt response missing 'content' array",
    )?;
    let text = qerr(
        extract_text_from_parts(parts),
        "Anthropic prompt response missing text content",
    )?;
    let stop = json_str(&json, "stop_reason").map(str::to_string);
    Ok(finish_prompt_resp(&json, req_model, text, stop, false))
}

fn parse_tool_arguments(value: &JsonValue, provider: &str) -> RedDBResult<JsonValue> {
    if let Some(raw) = value.as_str() {
        return parse_response_json(raw, &format!("{provider} tool arguments"));
    }
    if value.as_object().is_some() {
        return Ok(value.clone());
    }
    Err(crate::err!(
        Query,
        "{provider} tool arguments must be a JSON object"
    ))
}

fn parse_openai_chat_response(body: &str, req_model: &str) -> RedDBResult<AiChatResponse> {
    let json = parse_response_json(body, "OpenAI chat")?;
    let ch = qerr(
        json_arr(&json, "choices").and_then(|c| c.first()),
        "OpenAI chat response contains no choices",
    )?;
    let msg = qerr(
        ch.get("message"),
        "OpenAI chat response missing assistant message",
    )?;
    let mut calls = Vec::new();
    for item in json_arr(msg, "tool_calls").unwrap_or(&[]) {
        let id = req_tool_str(item, "id", "OpenAI")?;
        let f = qerr(
            item.get("function"),
            "OpenAI tool call is missing `function`",
        )?;
        let name = req_tool_str(f, "name", "OpenAI")?;
        let args = qerr(
            f.get("arguments"),
            "OpenAI tool call is missing `arguments`",
        )?;
        calls.push(AiToolCall {
            id: id.into(),
            name: name.into(),
            arguments: parse_tool_arguments(args, "OpenAI")?,
        });
    }
    let stop = json_str(ch, "finish_reason").map(str::to_string);
    finish_chat_resp(
        &json,
        req_model,
        extract_openai_message_text(msg),
        calls,
        stop,
        true,
    )
}

fn parse_anthropic_chat_response(body: &str, req_model: &str) -> RedDBResult<AiChatResponse> {
    let json = parse_response_json(body, "Anthropic chat")?;
    let content = qerr(
        json_arr(&json, "content"),
        "Anthropic chat response missing 'content' array",
    )?;
    let mut calls = Vec::new();
    for blk in content
        .iter()
        .filter(|b| json_str(b, "type") == Some("tool_use"))
    {
        let id = req_tool_str(blk, "id", "Anthropic")?;
        let name = req_tool_str(blk, "name", "Anthropic")?;
        let args = qerr(blk.get("input"), "Anthropic tool call is missing `input`")?;
        calls.push(AiToolCall {
            id: id.into(),
            name: name.into(),
            arguments: parse_tool_arguments(args, "Anthropic")?,
        });
    }
    let stop = json_str(&json, "stop_reason").map(str::to_string);
    finish_chat_resp(
        &json,
        req_model,
        extract_text_from_parts(content),
        calls,
        stop,
        false,
    )
}

fn parse_openai_embedding_response(body: &str) -> RedDBResult<OpenAiEmbeddingResponse> {
    let json = parse_response_json(body, "OpenAI embeddings")?;
    let data = qerr(
        json_arr(&json, "data"),
        "OpenAI response missing 'data' array",
    )?;
    let mut rows = Vec::with_capacity(data.len());
    for (pos, item) in data.iter().enumerate() {
        let idx = json_u64(item, "index")
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(pos);
        let vals = qerr(
            json_arr(item, "embedding"),
            "OpenAI response contains item without 'embedding' array",
        )?;
        crate::bail_if!(
            vals.is_empty(),
            RedDBError::query("OpenAI response contains empty embedding vector")
        );
        let emb = vals
            .iter()
            .map(|v| {
                qerr(
                    v.as_f64(),
                    "OpenAI response contains non-numeric embedding value",
                )
                .map(|n| n as f32)
            })
            .collect::<RedDBResult<Vec<f32>>>()?;
        rows.push((idx, emb));
    }
    rows.sort_by_key(|(idx, _)| *idx);
    let usage = json.get("usage");
    Ok(OpenAiEmbeddingResponse {
        provider: "openai",
        model: model_or(&json, DEFAULT_OPENAI_EMBEDDING_MODEL),
        embeddings: rows.into_iter().map(|(_, e)| e).collect(),
        prompt_tokens: usage.and_then(|u| json_u64(u, "prompt_tokens")),
        total_tokens: usage.and_then(|u| json_u64(u, "total_tokens")),
    })
}

fn trim_non_empty(s: String) -> Option<String> {
    let t = s.trim();
    (!t.is_empty()).then(|| t.to_string())
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name).ok().and_then(trim_non_empty)
}

fn kv_non_empty<F: Fn(&str) -> RedDBResult<Option<String>>>(kv: &F, key: &str) -> Option<String> {
    kv(key).ok().flatten().and_then(trim_non_empty)
}

fn kv_non_empty_checked<F: Fn(&str) -> RedDBResult<Option<String>>>(
    kv: &F,
    key: &str,
) -> RedDBResult<Option<String>> {
    Ok(kv(key)?.and_then(trim_non_empty))
}

fn runtime_config_text<P: RuntimeEntityPort + ?Sized>(
    runtime: &P,
    key: &str,
) -> RedDBResult<Option<String>> {
    Ok(match runtime.red_config_entry(key)? {
        Some((reddb_types::Value::Text(s), _)) => Some(s.to_string()),
        _ => None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AiProvider {
    OpenAi,
    Anthropic,
    Groq,
    OpenRouter,
    OpenAiCompat,
    RedRouter,
    Together,
    Venice,
    Ollama,
    DeepSeek,
    MiniMax,
    HuggingFace,
    Local,
    Custom(String),
}

impl AiProvider {
    pub fn token(&self) -> &str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Groq => "groq",
            Self::OpenRouter => "openrouter",
            Self::OpenAiCompat => "openai-compat",
            Self::RedRouter => "red-router",
            Self::Together => "together",
            Self::Venice => "venice",
            Self::Ollama => "ollama",
            Self::DeepSeek => "deepseek",
            Self::MiniMax => "minimax",
            Self::HuggingFace => "huggingface",
            Self::Local => "local",
            Self::Custom(name) => name.as_str(),
        }
    }

    fn env_prefix(&self) -> String {
        self.token().replace('-', "_").to_ascii_uppercase()
    }

    pub fn default_prompt_model(&self) -> &str {
        match self {
            Self::OpenAi | Self::Custom(_) | Self::OpenAiCompat | Self::RedRouter => {
                DEFAULT_OPENAI_PROMPT_MODEL
            }
            Self::Anthropic => DEFAULT_ANTHROPIC_PROMPT_MODEL,
            Self::Groq => "llama-3.3-70b-versatile",
            Self::OpenRouter => "auto",
            Self::Together => "meta-llama/Meta-Llama-3-8B-Instruct",
            Self::Venice => "llama-3.3-70b",
            Self::Ollama => "llama3",
            Self::DeepSeek => "deepseek-chat",
            Self::MiniMax => "abab6.5s-chat",
            Self::HuggingFace => "mistralai/Mistral-7B-Instruct-v0.3",
            Self::Local => "sentence-transformers/all-MiniLM-L6-v2",
        }
    }

    pub fn prompt_model_env_name(&self) -> String {
        format!("REDDB_{}_PROMPT_MODEL", self.env_prefix())
    }

    pub fn default_embedding_model(&self) -> &str {
        match self {
            Self::Ollama => "nomic-embed-text",
            Self::OpenRouter => "openai/text-embedding-3-small",
            Self::Venice => "text-embedding-bge-m3",
            Self::MiniMax => "embo-01",
            Self::HuggingFace | Self::Local => "sentence-transformers/all-MiniLM-L6-v2",
            _ => DEFAULT_OPENAI_EMBEDDING_MODEL,
        }
    }

    pub fn default_api_base(&self) -> &str {
        match self {
            Self::OpenAi => DEFAULT_OPENAI_API_BASE,
            Self::Anthropic => DEFAULT_ANTHROPIC_API_BASE,
            Self::Groq => "https://api.groq.com/openai/v1",
            Self::OpenRouter => "https://openrouter.ai/api/v1",
            Self::Together => "https://api.together.xyz/v1",
            Self::Venice => "https://api.venice.ai/api/v1",
            Self::Ollama => "http://localhost:11434/v1",
            Self::DeepSeek => "https://api.deepseek.com/v1",
            Self::MiniMax => "https://api.minimax.chat/v1",
            Self::HuggingFace => "https://api-inference.huggingface.co",
            Self::Local => "local",
            Self::Custom(base) => base.as_str(),
            Self::OpenAiCompat | Self::RedRouter => "",
        }
    }

    pub fn api_base_env_name(&self) -> String {
        format!("REDDB_{}_API_BASE", self.env_prefix())
    }

    pub fn default_key_env_name(&self) -> String {
        format!("REDDB_{}_API_KEY", self.env_prefix())
    }

    pub fn alias_key_env_name(&self, alias: &str) -> String {
        format!(
            "REDDB_{}_API_KEY_{}",
            self.env_prefix(),
            normalize_alias_token(alias)
        )
    }

    pub fn resolve_api_base(&self) -> String {
        env_non_empty(&self.api_base_env_name())
            .unwrap_or_else(|| self.default_api_base().to_string())
    }

    pub fn resolve_api_base_checked<F: Fn(&str) -> RedDBResult<Option<String>>>(
        &self,
        kv_getter: &F,
    ) -> RedDBResult<String> {
        let endpoint = match env_non_empty(&self.api_base_env_name()) {
            Some(v) => v,
            None => kv_non_empty_checked(kv_getter, &provider_base_url_key(self))?
                .unwrap_or_else(|| self.default_api_base().to_string()),
        };
        if !matches!(self, Self::Local) {
            crate::bail_if!(
                endpoint.is_empty(),
                Query,
                "missing {} endpoint; set {} or '{}' alongside the API key",
                self.token(),
                self.api_base_env_name(),
                provider_base_url_key(self),
            );
            validate_custom_provider_url(&endpoint)?;
        }
        Ok(endpoint)
    }

    pub fn requires_explicit_endpoint(&self) -> bool {
        matches!(self, Self::OpenAiCompat | Self::RedRouter | Self::Custom(_))
    }

    pub fn is_openai_compatible(&self) -> bool {
        !matches!(self, Self::Anthropic | Self::HuggingFace | Self::Local)
    }

    pub fn requires_api_key(&self) -> bool {
        !matches!(self, Self::Ollama | Self::Local)
    }

    pub fn supports_embeddings(&self) -> bool {
        Modalities::for_provider(self.token()).embed
    }
}

pub fn parse_provider(name: &str) -> RedDBResult<AiProvider> {
    let name = name.trim();
    match name.to_ascii_lowercase().as_str() {
        "openai" => Ok(AiProvider::OpenAi),
        "anthropic" => Ok(AiProvider::Anthropic),
        "groq" => Ok(AiProvider::Groq),
        "openrouter" | "open_router" => Ok(AiProvider::OpenRouter),
        "openai-compat" | "openai_compat" => Ok(AiProvider::OpenAiCompat),
        "red-router" | "red_router" => Ok(AiProvider::RedRouter),
        "together" => Ok(AiProvider::Together),
        "venice" => Ok(AiProvider::Venice),
        "ollama" => Ok(AiProvider::Ollama),
        "deepseek" | "deep_seek" => Ok(AiProvider::DeepSeek),
        "minimax" | "mini_max" => Ok(AiProvider::MiniMax),
        "huggingface" | "hf" => Ok(AiProvider::HuggingFace),
        "local" => Ok(AiProvider::Local),
        other if other.starts_with("http://") || other.starts_with("https://") => {
            validate_custom_provider_url(name)?;
            Ok(AiProvider::Custom(name.to_string()))
        }
        other => Err(crate::err!(
            Query,
            "unsupported AI provider '{other}'; expected: openai, anthropic, groq, \
             openrouter, openai-compat, red-router, together, venice, ollama, deepseek, minimax, huggingface, local"
        )),
    }
}

pub const EMBEDDING_CAPABLE_PROVIDERS: &str =
    "openai, ollama, openrouter, openai-compat, red-router, together, venice, minimax, huggingface, local";

pub fn provider_base_url_key(provider: &AiProvider) -> String {
    format!("ai.providers.{}.base_url", provider.token())
}

pub fn provider_models_key(provider: &AiProvider, modality: &str) -> String {
    format!("ai.providers.{}.models.{modality}", provider.token())
}

pub fn validate_ai_config_key_on_write(key: &str) -> RedDBResult<()> {
    let key = key.trim();
    crate::bail_if!(
        key.starts_with("ai.") && key.ends_with(".base_url") && !key.starts_with("ai.providers."),
        Query,
        "AI config key '{key}' uses the removed per-credential base-URL shape; set \
         'ai.providers.<provider>.base_url' instead (ADR-0068 clean break)"
    );
    Ok(())
}

pub fn resolve_default_provider<F: Fn(&str) -> RedDBResult<Option<String>>>(
    kv_getter: &F,
) -> RedDBResult<AiProvider> {
    if let Some(value) = env_non_empty("REDDB_AI_PROVIDER") {
        return parse_provider(&value);
    }
    for key in [
        "ai.ask.provider",
        "ai.inference.provider",
        "ai.default.provider",
    ] {
        if let Some(value) = kv_non_empty_checked(kv_getter, key)? {
            return parse_provider(&value);
        }
    }
    Ok(resolve_provider_mode(kv_getter).map_or(AiProvider::OpenAi, provider_mode_to_provider))
}

pub fn resolve_default_model<F: Fn(&str) -> RedDBResult<Option<String>>>(
    provider: &AiProvider,
    kv_getter: &F,
) -> String {
    env_non_empty("REDDB_AI_MODEL")
        .or_else(|| env_non_empty(&provider.prompt_model_env_name()))
        .or_else(|| kv_non_empty(kv_getter, "ai.ask.model"))
        .or_else(|| kv_non_empty(kv_getter, &provider_models_key(provider, "inference")))
        .or_else(|| kv_non_empty(kv_getter, "ai.default.model"))
        .unwrap_or_else(|| provider.default_prompt_model().to_string())
}

pub fn resolve_embeddings_provider<F: Fn(&str) -> RedDBResult<Option<String>>>(
    kv_getter: &F,
) -> RedDBResult<AiProvider> {
    let provider = if let Some(v) = env_non_empty("REDDB_AI_EMBEDDINGS_PROVIDER") {
        parse_provider(&v)?
    } else if let Some(v) = kv_non_empty_checked(kv_getter, "ai.embeddings.provider")? {
        parse_provider(&v)?
    } else {
        resolve_default_provider(kv_getter)?
    };
    ensure_provider_supports_embeddings(&provider)?;
    Ok(provider)
}

pub fn ensure_provider_supports_embeddings(provider: &AiProvider) -> RedDBResult<()> {
    crate::bail_if!(
        !provider.supports_embeddings(),
        Query,
        "the embeddings task pointer 'ai.embeddings.provider' names '{}', which \
         has no embeddings API. Point it at a capable provider ({}) — RedDB never silently \
         re-routes embeddings to a different provider than the one you named.",
        provider.token(),
        EMBEDDING_CAPABLE_PROVIDERS
    );
    Ok(())
}

pub fn resolve_embeddings_model<F: Fn(&str) -> RedDBResult<Option<String>>>(
    provider: &AiProvider,
    kv_getter: &F,
) -> String {
    env_non_empty(&format!("REDDB_{}_EMBEDDING_MODEL", provider.env_prefix()))
        .or_else(|| env_non_empty("REDDB_OPENAI_EMBEDDING_MODEL"))
        .or_else(|| kv_non_empty(kv_getter, &provider_models_key(provider, "embeddings")))
        .or_else(|| env_non_empty("REDDB_AI_MODEL"))
        .unwrap_or_else(|| provider.default_embedding_model().to_string())
}

pub fn resolve_ask_planner_model<F: Fn(&str) -> RedDBResult<Option<String>>>(
    kv_getter: &F,
    fallback_model: &str,
) -> String {
    kv_non_empty(kv_getter, "ai.ask.planner_model").unwrap_or_else(|| fallback_model.to_string())
}

pub fn resolve_ask_effort<F: Fn(&str) -> RedDBResult<Option<String>>>(
    kv_getter: &F,
) -> Option<String> {
    kv_non_empty(kv_getter, "ai.ask.effort")
}

pub fn resolve_defaults_from_runtime(runtime: &RedDBRuntime) -> RedDBResult<(AiProvider, String)> {
    resolve_defaults_from_runtime_port(runtime)
}

pub fn resolve_prompt_model_from_runtime(
    runtime: &RedDBRuntime,
    provider: &AiProvider,
    explicit: Option<&str>,
) -> String {
    explicit
        .map(str::to_string)
        .unwrap_or_else(|| resolve_default_model(provider, &|k| runtime_config_text(runtime, k)))
}

pub fn resolve_ask_planner_model_from_runtime(
    runtime: &RedDBRuntime,
    fallback_model: &str,
) -> String {
    resolve_ask_planner_model(&|k| runtime_config_text(runtime, k), fallback_model)
}

pub fn resolve_defaults_from_runtime_port<P: RuntimeEntityPort + ?Sized>(
    runtime: &P,
) -> RedDBResult<(AiProvider, String)> {
    let kv = |k: &str| runtime_config_text(runtime, k);
    let provider = resolve_default_provider(&kv)?;
    Ok((provider.clone(), resolve_default_model(&provider, &kv)))
}

pub fn resolve_embeddings_provider_from_runtime<P: RuntimeEntityPort + ?Sized>(
    runtime: &P,
    explicit: &str,
) -> RedDBResult<AiProvider> {
    let explicit = explicit.trim();
    if !explicit.is_empty() {
        let provider = parse_provider(explicit)?;
        ensure_provider_supports_embeddings(&provider)?;
        return Ok(provider);
    }
    resolve_embeddings_provider(&|k| runtime_config_text(runtime, k))
}

pub fn resolve_embeddings_model_from_runtime<P: RuntimeEntityPort + ?Sized>(
    runtime: &P,
    provider: &AiProvider,
    explicit: Option<&str>,
) -> String {
    explicit
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| resolve_embeddings_model(provider, &|k| runtime_config_text(runtime, k)))
}

fn lookup_vault_or_secret_ref<F: Fn(&str) -> RedDBResult<Option<String>>>(
    provider: &AiProvider,
    alias: &str,
    kv_getter: &F,
) -> RedDBResult<Option<String>> {
    if let Some(key) = kv_getter(&ai_api_secret_path(provider, alias))? {
        if !key.trim().is_empty() {
            return Ok(Some(key));
        }
    }
    if let Some(secret_ref) = kv_getter(&ai_api_secret_ref_config_key(provider, alias))? {
        let secret_ref = secret_ref.trim();
        validate_ai_secret_ref(secret_ref)?;
        if let Some(key) = kv_getter(secret_ref)? {
            if !key.trim().is_empty() {
                return Ok(Some(key));
            }
        }
    }
    Ok(None)
}

pub fn resolve_api_key<F: Fn(&str) -> RedDBResult<Option<String>>>(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    kv_getter: F,
) -> RedDBResult<String> {
    let configured = if credential_alias.is_none() {
        kv_getter(&format!("ai.providers.{}.credential", provider.token()))?
    } else {
        None
    };
    let named = credential_alias
        .or(configured.as_deref())
        .map(str::trim)
        .filter(|a| !a.is_empty() && *a != "default");
    let alias = named.unwrap_or("default");
    if let Some(key) = lookup_vault_or_secret_ref(provider, alias, &kv_getter)? {
        return Ok(key);
    }
    let env_name = match named {
        Some(a) => provider.alias_key_env_name(a),
        None => provider.default_key_env_name(),
    };
    if let Some(key) = env_non_empty(&env_name) {
        return Ok(key);
    }
    reject_removed_credential_paths(provider, alias, &kv_getter)?;
    if named.is_none() && !provider.requires_api_key() {
        return Ok(String::new());
    }
    let path = ai_api_secret_path(provider, alias);
    match named {
        Some(a) => crate::bail!(
            Query,
            "credential '{a}' not found for {}. Set env {env_name} or store it in the vault at '{path}'",
            provider.token()
        ),
        None => crate::bail!(
            Query,
            "missing {} API key. Set {env_name} or store it in the vault at '{path}'",
            provider.token()
        ),
    }
}

fn validate_ai_secret_ref(secret_ref: &str) -> RedDBResult<()> {
    crate::bail_if!(
        !secret_ref
            .to_ascii_lowercase()
            .starts_with("red.secret.ai."),
        Query,
        "secret_ref '{secret_ref}' must reference a vault key under red.secret.ai.*"
    );
    Ok(())
}

fn tok_alias<'a>(p: &'a AiProvider, a: &str) -> (&'a str, String) {
    (p.token(), normalize_credential_alias_path(a))
}

pub fn ai_api_secret_path(provider: &AiProvider, alias: &str) -> String {
    let (t, a) = tok_alias(provider, alias);
    format!("red.secret.ai.providers.{t}.tokens.{a}")
}

pub fn ai_api_secret_ref_config_key(provider: &AiProvider, alias: &str) -> String {
    let (t, a) = tok_alias(provider, alias);
    format!("ai.providers.{t}.tokens.{a}.secret_ref")
}

fn removed_vault_api_key_path(provider: &AiProvider, alias: &str) -> String {
    let (t, a) = tok_alias(provider, alias);
    format!("red.secret.ai.{t}.{a}.api_key")
}

fn removed_plaintext_config_key(provider: &AiProvider, alias: &str) -> String {
    let (t, a) = tok_alias(provider, alias);
    format!("ai.{t}.{a}.key")
}

fn reject_removed_credential_paths<F: Fn(&str) -> RedDBResult<Option<String>>>(
    provider: &AiProvider,
    alias: &str,
    kv_getter: &F,
) -> RedDBResult<()> {
    let new_path = ai_api_secret_path(provider, alias);
    for removed in [
        removed_vault_api_key_path(provider, alias),
        removed_plaintext_config_key(provider, alias),
    ] {
        if kv_getter(&removed)?.is_some_and(|v| !v.trim().is_empty()) {
            crate::bail!(
                Query,
                "AI credential found at removed path '{removed}'. The AI credential vault \
                 path changed (issue #1745): store the token at '{new_path}' instead. The \
                 old vault path shape and the legacy plaintext config path are no longer read."
            );
        }
    }
    Ok(())
}

fn normalize_credential_alias_path(alias: &str) -> String {
    let alias = alias.trim();
    if alias.is_empty() {
        "default".to_string()
    } else {
        alias.to_ascii_lowercase()
    }
}

fn normalize_alias_token(alias: &str) -> String {
    let mut out: String = alias
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    while out.contains("__") {
        out = out.replace("__", "_");
    }
    out.trim_matches('_').to_string()
}

pub struct AiConnection {
    pub api_base: String,
    pub api_key: String,
}

pub fn resolve_connection<F: Fn(&str) -> RedDBResult<Option<String>>>(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    kv_getter: &F,
) -> RedDBResult<AiConnection> {
    Ok(AiConnection {
        api_base: provider.resolve_api_base_checked(kv_getter)?,
        api_key: resolve_api_key(provider, credential_alias, kv_getter)?,
    })
}

pub fn resolve_connection_from_runtime(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    runtime: &RedDBRuntime,
) -> RedDBResult<AiConnection> {
    Ok(AiConnection {
        api_base: provider.resolve_api_base_checked(&|k| runtime_config_text(runtime, k))?,
        api_key: resolve_api_key_from_runtime(provider, credential_alias, runtime)?,
    })
}

pub fn resolve_api_key_from_runtime(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    runtime: &RedDBRuntime,
) -> RedDBResult<String> {
    let configured = if credential_alias.is_none() {
        runtime_config_text(
            runtime,
            &format!("ai.providers.{}.credential", provider.token()),
        )?
    } else {
        None
    };
    let credential_alias = credential_alias.or(configured.as_deref());
    let alias_for_audit = credential_alias.unwrap_or("default").to_string();
    let provider_token = provider.token().to_string();
    let audited = std::cell::RefCell::new(Vec::<(String, bool)>::new());
    let result = resolve_api_key(provider, credential_alias, |kv_key| {
        let val = if kv_key.starts_with("red.secret.") {
            runtime.vault_kv_get(kv_key)
        } else {
            runtime_config_text(runtime, kv_key)?
        };
        audited
            .borrow_mut()
            .push((kv_key.to_string(), val.is_some()));
        Ok(val)
    });
    let principal = crate::runtime::impl_core::current_auth_identity_for_audit()
        .map_or_else(|| "system".to_string(), |(u, _)| u);
    let paths_json: Vec<crate::serde_json::Value> = audited
        .into_inner()
        .iter()
        .map(|(p, hit)| crate::serde_json::json!({ "path": p, "hit": hit }))
        .collect();
    runtime.audit_log().record(
        "ai.credential.resolve",
        &principal,
        &format!("ai.credential:{provider_token}/{alias_for_audit}"),
        if result.is_ok() { "hit" } else { "miss" },
        crate::serde_json::json!({
            "provider": provider_token,
            "alias": alias_for_audit,
            "paths_checked": paths_json,
        }),
    );
    result
}

fn hf_post_json(url: &str, api_key: &str, payload: String, timeout: u64) -> RedDBResult<JsonValue> {
    let (status, body) = http_post_json(url, api_key, &[], payload, timeout)
        .map_err(|e| crate::err!(Query, "HuggingFace API error: {e}"))?;
    crate::bail_if!(
        !(200..300).contains(&status),
        Query,
        "HuggingFace API error (status {status}): {body}"
    );
    crate::serde_json::from_str(&body)
        .map_err(|e| crate::err!(Query, "HuggingFace response parse error: {e}"))
}

pub fn huggingface_embeddings(
    api_key: &str,
    model: &str,
    inputs: &[String],
    api_base: &str,
) -> RedDBResult<OpenAiEmbeddingResponse> {
    let url = format!("{api_base}/pipeline/feature-extraction/{model}");
    let mut embeddings = Vec::with_capacity(inputs.len());
    for input in inputs {
        let payload = crate::serde_json::json!({ "inputs": input }).to_string_compact();
        let body = hf_post_json(&url, api_key, payload, 90)?;
        let JsonValue::Array(outer) = &body else {
            return Err(RedDBError::query(
                "unexpected HuggingFace embedding response format",
            ));
        };
        embeddings.push(
            outer
                .iter()
                .filter_map(|v| v.as_f64().map(|n| n as f32))
                .collect(),
        );
    }
    Ok(OpenAiEmbeddingResponse {
        provider: "huggingface",
        model: model.to_string(),
        embeddings,
        prompt_tokens: None,
        total_tokens: None,
    })
}

pub fn huggingface_prompt(
    api_key: &str,
    model: &str,
    prompt: &str,
    temperature: Option<f32>,
    max_tokens: Option<usize>,
    api_base: &str,
) -> RedDBResult<AiPromptResponse> {
    let url = format!("{api_base}/models/{model}");
    let mut params = crate::json_map!({ "max_new_tokens": max_tokens.unwrap_or(512) as f64 });
    insert_opt_num(&mut params, "temperature", temperature.map(f64::from));
    let payload =
        crate::serde_json::json!({ "inputs": prompt, "parameters": JsonValue::Object(params) })
            .to_string_compact();
    let body = hf_post_json(&url, api_key, payload, 120)?;
    let target = match &body {
        JsonValue::Array(arr) => arr.first(),
        other => Some(other),
    };
    let output_text = target
        .and_then(|v| json_str(v, "generated_text"))
        .unwrap_or("")
        .to_string();
    Ok(AiPromptResponse {
        provider: "huggingface",
        model: model.to_string(),
        output_text,
        output_chunks: None,
        prompt_tokens: None,
        completion_tokens: None,
        total_tokens: None,
        stop_reason: None,
    })
}

const LOCAL_MODELS_DISABLED_MESSAGE: &str = "local embeddings require the `local-models` feature \
flag at engine build time. Build with: cargo build --features local-models. Alternatively, use \
the 'ollama' provider with a local Ollama server.";

const LOCAL_EMBEDDINGS_NOT_IMPLEMENTED_MESSAGE: &str = "local embeddings are registered by the \
`local-models` feature, but local model artifact execution is not implemented in this slice. \
Alternatively, use the 'ollama' provider with a local Ollama server.";

const LOCAL_PROMPT_OUT_OF_SCOPE_MESSAGE: &str = "local prompt and generation are out of scope for \
the `local-models` feature; the local provider contract is embeddings-only for this slice.";

pub fn local_embeddings_unavailable_error() -> RedDBError {
    if cfg!(feature = "local-models") {
        RedDBError::Query(LOCAL_EMBEDDINGS_NOT_IMPLEMENTED_MESSAGE.to_string())
    } else {
        RedDBError::FeatureNotEnabled(LOCAL_MODELS_DISABLED_MESSAGE.to_string())
    }
}

pub fn local_prompt_unavailable_error() -> RedDBError {
    RedDBError::Query(LOCAL_PROMPT_OUT_OF_SCOPE_MESSAGE.to_string())
}

pub fn local_embeddings(
    _model_id: &str,
    _texts: &[String],
) -> RedDBResult<OpenAiEmbeddingResponse> {
    Err(local_embeddings_unavailable_error())
}

pub fn local_prompt(_model_id: &str, _prompt: &str) -> RedDBResult<AiPromptResponse> {
    Err(local_prompt_unavailable_error())
}

fn json_non_empty_str<'a>(payload: &'a JsonValue, key: &str) -> Option<&'a str> {
    json_str(payload, key)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn embeddings_to_json(embeddings: Vec<Vec<f32>>) -> JsonValue {
    let to_arr = |v: Vec<f32>| {
        JsonValue::Array(v.into_iter().map(|f| JsonValue::Number(f as f64)).collect())
    };
    JsonValue::Array(embeddings.into_iter().map(to_arr).collect())
}

fn grpc_collect_embedding_inputs(
    runtime: &RedDBRuntime,
    payload: &JsonValue,
) -> RedDBResult<Vec<String>> {
    if let Some(q) = json_non_empty_str(payload, "source_query") {
        return grpc_collect_inputs_from_source_query(runtime, payload, q);
    }
    if let Some(arr) = json_arr(payload, "inputs") {
        let mut out = Vec::with_capacity(arr.len());
        for (i, v) in arr.iter().enumerate() {
            let text = v
                .as_str()
                .ok_or_else(|| crate::err!(Query, "field 'inputs[{i}]' must be a string"))?;
            crate::bail_if!(
                text.trim().is_empty(),
                Query,
                "field 'inputs[{i}]' cannot be empty"
            );
            out.push(text.to_string());
        }
        crate::bail_if!(
            out.is_empty(),
            RedDBError::query("field 'inputs' must be a non-empty array of strings")
        );
        return Ok(out);
    }
    if let Some(single) = json_non_empty_str(payload, "input") {
        return Ok(vec![single.to_string()]);
    }
    Err(RedDBError::query(
        "provide either 'input', 'inputs', or 'source_query'",
    ))
}

fn grpc_collect_inputs_from_source_query(
    runtime: &RedDBRuntime,
    payload: &JsonValue,
    source_query: &str,
) -> RedDBResult<Vec<String>> {
    let result = runtime
        .execute_query(source_query)
        .map_err(|e| crate::err!(Query, "source_query failed: {e}"))?;
    let mode = json_non_empty_str(payload, "source_mode")
        .unwrap_or("row")
        .to_ascii_lowercase();
    let filter = match mode.as_str() {
        "row" => Some(qerr(
            json_non_empty_str(payload, "source_field"),
            "field 'source_field' is required when source_mode='row'",
        )?),
        "result" => None,
        other => crate::bail!(
            Query,
            "field 'source_mode' must be 'row' or 'result' (got '{other}')"
        ),
    };
    let mut out = Vec::new();
    for rec in &result.result.records {
        for (k, v) in rec.iter_fields() {
            if filter.is_some_and(|f| k.as_ref() != f) {
                continue;
            }
            if let reddb_types::Value::Text(s) = v {
                let t = s.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
        }
    }
    crate::bail_if!(
        out.is_empty(),
        RedDBError::query("source_query produced zero non-empty text inputs")
    );
    Ok(out)
}

pub fn grpc_embeddings(runtime: &RedDBRuntime, payload: &JsonValue) -> RedDBResult<JsonValue> {
    let provider = match json_non_empty_str(payload, "provider") {
        Some(name) => parse_provider(name)?,
        None => resolve_embeddings_provider_from_runtime(runtime, "")?,
    };
    if matches!(provider, AiProvider::Groq | AiProvider::DeepSeek) {
        ensure_provider_supports_embeddings(&provider)?;
    }
    match &provider {
        AiProvider::Anthropic => {
            return Err(RedDBError::query(
                "Anthropic does not offer an embeddings API. \
                 Re-issue the request against an OpenAI-compatible \
                 provider (openai, ollama, openrouter, together, \
                 venice, red-router), HuggingFace, or a custom base URL — \
                 RedDB does not silently route embeddings to a \
                 different provider than the one you named.",
            ));
        }
        AiProvider::Local => return grpc_embeddings_local(runtime, payload),
        _ => {}
    }

    let inputs = grpc_collect_embedding_inputs(runtime, payload)?;
    let model =
        resolve_embeddings_model_from_runtime(runtime, &provider, json_str(payload, "model"));
    let AiConnection { api_key, api_base } =
        resolve_connection_from_runtime(&provider, json_str(payload, "credential"), runtime)?;
    let dimensions = json_u64(payload, "dimensions")
        .and_then(|v| usize::try_from(v).ok())
        .filter(|v| *v > 0);
    let response = match &provider {
        AiProvider::HuggingFace => huggingface_embeddings(&api_key, &model, &inputs, &api_base)?,
        _ => {
            let transport = AiTransport::from_runtime(runtime);
            let req = OpenAiEmbeddingRequest {
                api_key,
                model,
                inputs,
                dimensions,
                api_base,
            };
            crate::runtime::ai::block_on_ai(async move {
                openai_embeddings_async(&transport, req).await
            })
            .and_then(|r| r)?
        }
    };
    let mut obj = crate::json_map!({
        "provider": response.provider.to_string(),
        "model": response.model,
        "embeddings": embeddings_to_json(response.embeddings),
    });
    insert_opt_num(
        &mut obj,
        "prompt_tokens",
        response.prompt_tokens.map(|n| n as f64),
    );
    insert_opt_num(
        &mut obj,
        "total_tokens",
        response.total_tokens.map(|n| n as f64),
    );
    Ok(JsonValue::Object(obj))
}

fn grpc_embeddings_local(runtime: &RedDBRuntime, payload: &JsonValue) -> RedDBResult<JsonValue> {
    crate::runtime::ai::local_embedding::ensure_local_embedding_available()?;
    let model_name = json_non_empty_str(payload, "model")
        .ok_or_else(|| {
            RedDBError::query(
                "field 'model' is required for the local provider and must be the \
                 registered local model name (see POST /ai/models)",
            )
        })?
        .to_string();
    let inputs = grpc_collect_embedding_inputs(runtime, payload)?;
    let r = crate::runtime::ai::local_embedding::embed_local(runtime, &model_name, inputs)?;
    Ok(crate::json!({
        "provider": r.provider.to_string(),
        "model": r.name,
        "model_source": r.source,
        "model_revision": r.revision,
        "model_engine": r.engine,
        "dimensions": r.dimensions as f64,
        "embeddings": embeddings_to_json(r.embeddings),
    }))
}

pub fn grpc_prompt(_runtime: &RedDBRuntime, _payload: &JsonValue) -> RedDBResult<JsonValue> {
    Err(RedDBError::FeatureNotEnabled(
        "AI prompt via gRPC requires HTTP endpoint; use POST /ai/prompt".to_string(),
    ))
}

pub fn grpc_credentials(_runtime: &RedDBRuntime, _payload: &JsonValue) -> RedDBResult<JsonValue> {
    Err(RedDBError::FeatureNotEnabled(
        "AI credentials via gRPC requires HTTP endpoint; use POST /ai/credentials".to_string(),
    ))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenAiCompatUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct OpenAiCompatChatRequest {
    pub api_base: String,
    pub api_key: String,
    pub model: String,
    pub prompt: String,
    pub temperature: Option<f32>,
    pub seed: Option<u64>,
    pub max_output_tokens: Option<usize>,
    pub extra_headers: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct OpenAiCompatChatResponse {
    pub model: String,
    pub output_text: String,
    pub stop_reason: Option<String>,
    pub usage: OpenAiCompatUsage,
}

#[derive(Debug, Clone)]
pub struct OpenAiCompatEmbeddingsRequest {
    pub api_base: String,
    pub api_key: String,
    pub model: String,
    pub inputs: Vec<String>,
    pub dimensions: Option<usize>,
    pub extra_headers: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct OpenAiCompatEmbeddingsResponse {
    pub model: String,
    pub embeddings: Vec<Vec<f32>>,
    pub usage: OpenAiCompatUsage,
}

fn post_compat(
    url: &str,
    api_key: &str,
    extra_headers: &[(String, String)],
    payload: String,
    timeout: u64,
    failure: &str,
) -> RedDBResult<String> {
    let extra: Vec<(&str, &str)> = extra_headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    post_checked(
        url,
        api_key,
        &extra,
        payload,
        timeout,
        ("openai-compat", failure, true),
    )
}

pub fn openai_compat_chat(r: OpenAiCompatChatRequest) -> RedDBResult<OpenAiCompatChatResponse> {
    require_non_empty(&r.model, "openai-compat: model cannot be empty")?;
    require_non_empty(&r.prompt, "openai-compat: prompt cannot be empty")?;
    let url = format!("{}/chat/completions", r.api_base.trim_end_matches('/'));
    let payload = build_openai_prompt_payload(
        &r.model,
        &r.prompt,
        r.temperature,
        r.seed,
        r.max_output_tokens,
        false,
    );
    let body = post_compat(
        &url,
        &r.api_key,
        &r.extra_headers,
        payload,
        120,
        "openai-compat chat request failed",
    )?;
    let p = parse_openai_prompt_response(&body, &r.model)?;
    Ok(OpenAiCompatChatResponse {
        model: p.model,
        output_text: p.output_text,
        stop_reason: p.stop_reason,
        usage: OpenAiCompatUsage {
            input_tokens: p.prompt_tokens,
            output_tokens: p.completion_tokens,
            total_tokens: p.total_tokens,
        },
    })
}

pub fn openai_compat_embeddings(
    r: OpenAiCompatEmbeddingsRequest,
) -> RedDBResult<OpenAiCompatEmbeddingsResponse> {
    require_non_empty(&r.model, "openai-compat: embedding model cannot be empty")?;
    crate::bail_if!(
        r.inputs.is_empty(),
        RedDBError::query("openai-compat: at least one input is required")
    );
    let url = format!("{}/embeddings", r.api_base.trim_end_matches('/'));
    let payload = build_openai_embedding_payload(&r.model, &r.inputs, r.dimensions);
    let body = post_compat(
        &url,
        &r.api_key,
        &r.extra_headers,
        payload,
        90,
        "openai-compat embeddings request failed",
    )?;
    let p = parse_openai_embedding_response(&body)?;
    Ok(OpenAiCompatEmbeddingsResponse {
        model: p.model,
        embeddings: p.embeddings,
        usage: OpenAiCompatUsage {
            input_tokens: p.prompt_tokens,
            output_tokens: None,
            total_tokens: p.total_tokens,
        },
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AiProviderMode {
    OpenAiCompat,
    OpenAiNative,
    AnthropicNative,
}

impl AiProviderMode {
    pub fn token(&self) -> &'static str {
        match self {
            Self::OpenAiCompat => "openai-compat",
            Self::OpenAiNative => "openai-native",
            Self::AnthropicNative => "anthropic-native",
        }
    }
}

pub fn parse_provider_mode(name: &str) -> Option<AiProviderMode> {
    match name.trim().to_ascii_lowercase().as_str() {
        "openai-compat" | "openai_compat" | "openaicompat" => Some(AiProviderMode::OpenAiCompat),
        "openai-native" | "openai_native" | "openainative" => Some(AiProviderMode::OpenAiNative),
        "anthropic-native" | "anthropic_native" | "anthropicnative" => {
            Some(AiProviderMode::AnthropicNative)
        }
        _ => None,
    }
}

pub fn resolve_provider_mode<F: Fn(&str) -> RedDBResult<Option<String>>>(
    kv_getter: &F,
) -> Option<AiProviderMode> {
    std::env::var("REDDB_AI_PROVIDER_MODE")
        .ok()
        .and_then(|v| parse_provider_mode(&v))
        .or_else(|| {
            kv_getter("ai.provider")
                .ok()
                .flatten()
                .and_then(|v| parse_provider_mode(&v))
        })
}

pub fn provider_mode_to_provider(mode: AiProviderMode) -> AiProvider {
    match mode {
        AiProviderMode::OpenAiNative => AiProvider::OpenAi,
        AiProviderMode::AnthropicNative => AiProvider::Anthropic,
        AiProviderMode::OpenAiCompat => AiProvider::OpenAiCompat,
    }
}

pub(crate) fn validate_custom_provider_url(url: &str) -> RedDBResult<()> {
    use std::net::IpAddr;
    let uri = url
        .parse::<http::Uri>()
        .map_err(|_| RedDBError::query("AI endpoint must be an absolute http(s) URL"))?;
    crate::bail_if!(
        !matches!(uri.scheme_str(), Some("http" | "https"))
            || uri.host().is_none_or(str::is_empty)
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.query().is_some()
            || url.contains('#'),
        RedDBError::query(
            "AI endpoint must be an absolute http(s) URL without userinfo, query or fragment"
        )
    );
    if std::env::var("REDDB_AI_ALLOW_PRIVATE_PROVIDERS")
        .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "yes"))
    {
        return Ok(());
    }
    let (plaintext, rest) = match url.strip_prefix("https://") {
        Some(r) => (false, r),
        None => (true, url.strip_prefix("http://").unwrap_or(url)),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = match host_port.strip_prefix('[') {
        Some(s) => s.split(']').next().unwrap_or(s),
        None => host_port.split(':').next().unwrap_or(host_port),
    };
    let lower = host.to_ascii_lowercase();
    let ip = host.parse::<IpAddr>().ok().map(|ip| ip.to_canonical());
    let loopback = lower == "localhost"
        || lower.ends_with(".localhost")
        || ip.is_some_and(|addr| addr.is_loopback());
    crate::bail_if!(
        plaintext && !loopback,
        Query,
        "custom AI provider '{url}' must use https:// (plaintext http is only allowed for loopback hosts)"
    );
    if let Some(ip) = ip {
        let private = match ip {
            IpAddr::V4(v4) => {
                v4.is_private()
                    || v4.is_link_local()
                    || v4.is_broadcast()
                    || v4.is_multicast()
                    || v4.is_unspecified()
                    || (v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1]))
            }
            IpAddr::V6(v6) => {
                v6.is_multicast()
                    || v6.is_unspecified()
                    || (v6.segments()[0] & 0xfe00) == 0xfc00
                    || (v6.segments()[0] & 0xffc0) == 0xfe80
            }
        };
        crate::bail_if!(
            private && !loopback,
            Query,
            "custom AI provider '{url}' targets a private or link-local address; set REDDB_AI_ALLOW_PRIVATE_PROVIDERS=1 to allow"
        );
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;

    fn exec_all(rt: &RedDBRuntime, qs: &[&str]) {
        for q in qs {
            rt.execute_query(q).expect(q);
        }
    }

    fn openai_payload(
        m: &str,
        t: Option<f32>,
        s: Option<u64>,
        max: Option<usize>,
        stream: bool,
    ) -> JsonValue {
        parse_val(&build_openai_prompt_payload(m, "hello", t, s, max, stream))
    }

    fn parse_val(s: &str) -> JsonValue {
        JsonValue::from(parse_json(s).expect(""))
    }

    fn kv0() -> impl Fn(&str) -> RedDBResult<Option<String>> {
        |_| Ok(None)
    }

    fn kv1<'a>(k: &'a str, v: &'a str) -> impl Fn(&str) -> RedDBResult<Option<String>> + 'a {
        move |key| Ok((key == k).then(|| v.to_string()))
    }

    fn kv_map<'a>(
        pairs: &'a [(&'a str, &'a str)],
    ) -> impl Fn(&str) -> RedDBResult<Option<String>> + 'a {
        move |key| {
            Ok(pairs
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_string()))
        }
    }

    fn resolve_key(
        p: &AiProvider,
        alias: Option<&str>,
        pairs: &[(&str, &str)],
    ) -> RedDBResult<String> {
        resolve_api_key(p, alias, kv_map(pairs))
    }

    fn with_env<T>(name: &str, value: &str, f: impl FnOnce() -> T) -> T {
        std::env::set_var(name, value);
        let out = f();
        std::env::remove_var(name);
        out
    }

    fn assert_err<T>(res: RedDBResult<T>, pipes: &str) {
        let Err(err) = res else {
            panic!("expected error")
        };
        let msg = err.to_string();
        for n in pipes.split('|') {
            assert!(msg.contains(n), "expected {n} in {msg}");
        }
    }

    fn assert_prompt_resp(
        r: &AiPromptResponse,
        provider: &str,
        model: &str,
        text: &str,
        usage: (Option<u64>, Option<u64>, Option<u64>),
        stop: &str,
    ) {
        assert_eq!(r.provider, provider);
        assert_eq!(r.model, model);
        assert_eq!(r.output_text, text);
        assert_eq!(r.prompt_tokens, usage.0);
        assert_eq!(r.completion_tokens, usage.1);
        assert_eq!(r.total_tokens, usage.2);
        assert_eq!(r.stop_reason.as_deref(), Some(stop));
    }

    fn write_http(stream: &mut std::net::TcpStream, status_line: &str, body: &str) {
        let _ = write!(
            stream,
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
    }

    fn prompt_req(api_base: &str, model: &str, prompt: &str, stream: bool) -> OpenAiPromptRequest {
        OpenAiPromptRequest {
            api_key: "key".into(),
            model: model.into(),
            prompt: prompt.into(),
            temperature: None,
            seed: None,
            max_output_tokens: None,
            api_base: api_base.into(),
            stream,
        }
    }

    fn chat_fixture() -> AiChatRequest {
        AiChatRequest {
            messages: vec![
                AiChatMessage::System("system policy".into()),
                AiChatMessage::User("find passport 123".into()),
                AiChatMessage::Assistant {
                    content: None,
                    tool_calls: vec![AiToolCall {
                        id: "call_1".into(),
                        name: "reddb_find_field".into(),
                        arguments: crate::json!({ "field": "passport_number" }),
                    }],
                },
                AiChatMessage::ToolResult {
                    call_id: "call_1".into(),
                    name: "reddb_find_field".into(),
                    content: "authorized result".into(),
                },
            ],
            tools: vec![AiToolDefinition {
                name: "reddb_find_field".into(),
                description: "Find a visible field".into(),
                input_schema: crate::json!({ "type": "object" }),
            }],
            temperature: Some(0.0),
            seed: Some(7),
            max_output_tokens: Some(256),
        }
    }

    #[derive(Default)]
    struct CapturedRequest {
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: String,
    }

    fn parse_http_request(stream: &mut std::net::TcpStream) -> CapturedRequest {
        let (mut buf, mut data) = ([0u8; 8192], Vec::new());
        while let Ok(read) = stream.read(&mut buf) {
            if read == 0 {
                break;
            }
            data.extend_from_slice(&buf[..read]);
            let Some(idx) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let hlen = idx + 4;
            let hdr = String::from_utf8_lossy(&data[..idx]).into_owned();
            let mut lines = hdr.split("\r\n");
            let mut p = lines.next().unwrap_or("").split_whitespace();
            let (method, path) = (p.next().unwrap_or("").into(), p.next().unwrap_or("").into());
            let (mut headers, mut clen) = (Vec::new(), 0_usize);
            for line in lines {
                if let Some((k, v)) = line.split_once(':') {
                    let (k, v) = (k.trim().to_string(), v.trim().to_string());
                    if k.eq_ignore_ascii_case("content-length") {
                        clen = v.parse().unwrap_or(0);
                    }
                    headers.push((k, v));
                }
            }
            while data.len() < hlen + clen {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buf[..n]);
            }
            let body = String::from_utf8_lossy(&data[hlen..hlen + clen]).into();
            return CapturedRequest {
                method,
                path,
                headers,
                body,
            };
        }
        CapturedRequest::default()
    }

    fn spawn_mock(
        status: u16,
        response_body: &'static str,
    ) -> (String, Arc<Mutex<Option<CapturedRequest>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let addr = listener.local_addr().expect("");
        let captured = Arc::new(Mutex::new(None));
        let cap = Arc::clone(&captured);
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                *cap.lock().unwrap() = Some(parse_http_request(&mut stream));
                let sl = match status {
                    400 => "400 Bad Request",
                    401 => "401 Unauthorized",
                    500 => "500 Internal Server Error",
                    _ => "200 OK",
                };
                write_http(&mut stream, sl, response_body);
            }
        });
        (format!("http://{addr}"), captured)
    }

    fn spawn_counting_embeddings() -> (String, Arc<AtomicUsize>) {
        const BODY: &str = r#"{"data":[{"index":0,"embedding":[0.1,0.2]}],"choices":[{"message":{"role":"assistant","content":"hello"}}],"model":"m","usage":{"prompt_tokens":1,"total_tokens":1}}"#;
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let base = format!("http://{}", listener.local_addr().expect(""));
        let count = Arc::new(AtomicUsize::new(0));
        let requests = Arc::clone(&count);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                parse_http_request(&mut stream);
                requests.fetch_add(1, Ordering::SeqCst);
                write_http(&mut stream, "200 OK", BODY);
            }
        });
        (base, count)
    }

    pub(crate) fn runtime_with_counting_embeddings() -> (RedDBRuntime, Arc<AtomicUsize>) {
        let (base, count) = spawn_counting_embeddings();
        std::env::set_var("REDDB_VENICE_API_KEY", "synthetic");
        let rt = RedDBRuntime::mem();
        rt.exec(&format!(
            "SET CONFIG ai.providers.venice.base_url = '{base}'"
        ));
        (rt, count)
    }

    #[test]
    fn openai_chat_uses_native_tool_wire_contract() {
        let json = parse_val(&build_openai_chat_payload("gpt-test", &chat_fixture()));
        let msgs = json["messages"].as_array().expect("");
        let call = &msgs[2]["tool_calls"].as_array().unwrap()[0];
        assert_eq!(call["function"]["name"].as_str(), Some("reddb_find_field"));
        assert_eq!(msgs[3]["tool_call_id"].as_str(), Some("call_1"));
        assert!(json["tools"].as_array().is_some());
    }

    #[test]
    fn anthropic_chat_uses_native_tool_wire_contract() {
        let json = parse_val(&build_anthropic_chat_payload(
            "claude-test",
            &chat_fixture(),
        ));
        assert_eq!(json["system"].as_str(), Some("system policy"));
        let msgs = json["messages"].as_array().expect("");
        assert_eq!(
            msgs[1]["content"].as_array().unwrap()[0]["type"].as_str(),
            Some("tool_use")
        );
        assert_eq!(
            msgs[2]["content"].as_array().unwrap()[0]["tool_use_id"].as_str(),
            Some("call_1")
        );
    }

    #[test]
    fn native_provider_responses_preserve_structured_tool_calls() {
        let openai = parse_openai_chat_response(
            r#"{"model":"gpt-test","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_9","type":"function","function":{"name":"reddb_final_query","arguments":"{\"sql\":\"SELECT 1\",\"params\":[],\"purpose\":\"answer\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":4}}"#,
            "fallback",
        )
        .expect("");
        assert_eq!(openai.tool_calls[0].name, "reddb_final_query");
        assert_eq!(openai.total_tokens, Some(14));

        let anthropic = parse_anthropic_chat_response(
            r#"{"model":"claude-test","content":[{"type":"tool_use","id":"tool_2","name":"reddb_query","input":{"sql":"SELECT 1","params":[],"purpose":"inspect"}}],"stop_reason":"tool_use","usage":{"input_tokens":8,"output_tokens":3}}"#,
            "fallback",
        )
        .expect("");
        assert_eq!(anthropic.tool_calls[0].id, "tool_2");
        assert_eq!(anthropic.total_tokens, Some(11));
    }

    #[test]
    fn parse_openai_embedding_response_extracts_vectors() {
        let body = r#"{"object":"list","data":[{"object":"embedding","index":1,"embedding":[0.3,0.4]},{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":12,"total_tokens":12}}"#;
        let r = parse_openai_embedding_response(body).expect("");
        assert_eq!(r.provider, "openai");
        assert_eq!(r.model, "text-embedding-3-small");
        assert_eq!(r.embeddings, vec![vec![0.1, 0.2], vec![0.3, 0.4]]);
        assert_eq!(r.prompt_tokens, Some(12));
        assert_eq!(r.total_tokens, Some(12));
    }

    #[test]
    fn openai_error_message_extracts_nested_message() {
        let body = r#"{"error":{"message":"bad api key","type":"invalid_request_error"}}"#;
        assert_eq!(openai_error_message(body).as_deref(), Some("bad api key"));
    }

    #[test]
    fn parse_openai_prompt_response_extracts_text_and_usage() {
        let body = r#"{"id":"chatcmpl_1","object":"chat.completion","model":"gpt-4.1-mini","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"Resumo pronto."}}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}"#;
        let parsed = parse_openai_prompt_response(body, DEFAULT_OPENAI_PROMPT_MODEL).expect("");
        assert_prompt_resp(
            &parsed,
            "openai",
            "gpt-4.1-mini",
            "Resumo pronto.",
            (Some(10), Some(4), Some(14)),
            "stop",
        );
    }

    #[test]
    fn parse_anthropic_prompt_response_extracts_text_and_usage() {
        let body = r#"{"id":"msg_1","model":"claude-3-5-haiku-latest","type":"message","content":[{"type":"text","text":"Action complete."}],"usage":{"input_tokens":11,"output_tokens":5},"stop_reason":"end_turn"}"#;
        let parsed =
            parse_anthropic_prompt_response(body, DEFAULT_ANTHROPIC_PROMPT_MODEL).expect("");
        assert_prompt_resp(
            &parsed,
            "anthropic",
            "claude-3-5-haiku-latest",
            "Action complete.",
            (Some(11), Some(5), Some(16)),
            "end_turn",
        );
    }

    #[test]
    fn resolve_api_key_prefers_new_vault_path_over_removed_paths() {
        let (p, a) = (AiProvider::OpenAi, "vault_unit_alias");
        let (s, l, o) = (
            ai_api_secret_path(&p, a),
            removed_plaintext_config_key(&p, a),
            removed_vault_api_key_path(&p, a),
        );
        let k = resolve_key(
            &p,
            Some(a),
            &[(&s, "vault-key"), (&l, "stale-key"), (&o, "stale-key")],
        );
        assert_eq!(k.expect(""), "vault-key");
    }

    #[test]
    fn resolve_api_key_rejects_removed_plaintext_config_path() {
        let p = AiProvider::Custom("cred1745legacy".into());
        let (old, new) = (
            removed_plaintext_config_key(&p, "prod"),
            ai_api_secret_path(&p, "prod"),
        );
        assert_err(
            resolve_key(&p, Some("prod"), &[(&old, "stale-plaintext-key")]),
            &format!("{old}|{new}"),
        );
    }

    #[test]
    fn resolve_api_key_rejects_removed_vault_api_key_path() {
        let p = AiProvider::Custom("cred1745oldvault".into());
        let (old, new) = (
            removed_vault_api_key_path(&p, "default"),
            ai_api_secret_path(&p, "default"),
        );
        assert_err(
            resolve_key(&p, None, &[(&old, "stale-vault-key")]),
            &format!("{old}|{new}"),
        );
    }

    #[test]
    fn resolve_api_key_alias_token_overrides_default_per_request() {
        let p = AiProvider::OpenAi;
        let (d, pr) = (
            ai_api_secret_path(&p, "default"),
            ai_api_secret_path(&p, "prod"),
        );
        let pairs = [(d.as_str(), "default-token"), (pr.as_str(), "prod-token")];
        assert_eq!(
            resolve_key(&p, Some("prod"), &pairs).expect(""),
            "prod-token"
        );
        assert_eq!(resolve_key(&p, None, &pairs).expect(""), "default-token");
    }

    #[test]
    fn ai_api_secret_path_uses_providers_tokens_shape() {
        let p = AiProvider::OpenAi;
        assert_eq!(
            ai_api_secret_path(&p, "default"),
            "red.secret.ai.providers.openai.tokens.default"
        );
        assert_eq!(
            ai_api_secret_path(&p, "Prod"),
            "red.secret.ai.providers.openai.tokens.prod"
        );
    }

    #[test]
    fn resolve_api_key_uses_default_vault_secret_path() {
        let p = AiProvider::OpenAi;
        let s = ai_api_secret_path(&p, "default");
        assert_eq!(
            resolve_key(&p, None, &[(&s, "default-vault-key")]).expect(""),
            "default-vault-key"
        );
    }

    #[test]
    fn resolve_api_key_uses_env_when_no_vault_entry() {
        let p = AiProvider::Custom("cred1270envonly".into());
        let res = with_env(&p.default_key_env_name(), "env-fallback-key", || {
            resolve_key(&p, None, &[])
        });
        assert_eq!(res.expect(""), "env-fallback-key");
    }

    #[test]
    fn resolve_api_key_prefers_vault_over_env() {
        let p = AiProvider::Custom("cred1270both".into());
        let s = ai_api_secret_path(&p, "default");
        let res = with_env(&p.default_key_env_name(), "env-fallback-key", || {
            resolve_key(&p, None, &[(&s, "vault-managed-key")])
        });
        assert_eq!(res.expect(""), "vault-managed-key");
    }

    #[test]
    fn resolve_api_key_alias_prefers_vault_over_env() {
        let p = AiProvider::Custom("cred1270alias".into());
        let s = ai_api_secret_path(&p, "prod");
        let res = with_env(&p.alias_key_env_name("prod"), "env-alias-key", || {
            resolve_key(&p, Some("prod"), &[(&s, "vault-alias-key")])
        });
        assert_eq!(res.expect(""), "vault-alias-key");
    }

    #[test]
    fn resolve_api_key_alias_falls_back_to_env_without_vault() {
        let p = AiProvider::Custom("cred1270aliasenv".into());
        let res = with_env(&p.alias_key_env_name("prod"), "env-alias-key", || {
            resolve_key(&p, Some("prod"), &[])
        });
        assert_eq!(res.expect(""), "env-alias-key");
    }

    #[test]
    fn openai_prompt_payload_includes_temperature_and_seed_when_present() {
        let p = openai_payload("gpt-4.1-mini", Some(0.0), Some(42), Some(128), false);
        assert_eq!(
            (
                p["temperature"].as_f64(),
                p["seed"].as_u64(),
                p["max_tokens"].as_u64()
            ),
            (Some(0.0), Some(42), Some(128))
        );
    }

    #[test]
    fn openai_prompt_payload_omits_seed_when_none() {
        let p = openai_payload("gpt-4.1-mini", Some(0.0), None, None, false);
        assert!(p.get("seed").is_none() && p.get("stream").is_none());
        assert_eq!(p["temperature"].as_f64(), Some(0.0));
    }

    #[test]
    fn openai_prompt_payload_default_seed_is_portable_and_matches_audit() {
        use crate::runtime::ai::{determinism_decider as dd, provider_capabilities::Registry};
        let a = dd::decide(
            dd::Inputs {
                question: "what is the meaning of life?",
                sources_fingerprint: "abc123",
            },
            Registry::default().capabilities("openrouter"),
            dd::Overrides::default(),
            dd::Settings::default(),
        );
        let p = openai_payload(
            "google/gemini-2.5-flash-lite",
            a.temperature,
            a.seed,
            None,
            false,
        );
        let seed = p["seed"].as_u64().expect("");
        assert!(seed <= i32::MAX as u64 && Some(seed) == a.seed);
    }

    #[test]
    fn openai_prompt_payload_enables_stream_options() {
        let p = openai_payload("gpt-4.1-mini", Some(0.0), None, None, true);
        assert_eq!(
            (
                p["stream"].as_bool(),
                p["stream_options"]["include_usage"].as_bool()
            ),
            (Some(true), Some(true))
        );
    }

    #[test]
    fn openai_streaming_prompt_response_collects_delta_chunks() {
        let body = concat!(
            "data: {\"model\":\"gpt-test\",\"choices\":[{\"delta\":{\"content\":\"login \"},\"finish_reason\":null}]}\n\n",
            "data: {\"model\":\"gpt-test\",\"choices\":[{\"delta\":{\"content\":\"failed\"},\"finish_reason\":null}]}\n\n",
            "data: {\"model\":\"gpt-test\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":2,\"total_tokens\":14}}\n\n",
            "data: [DONE]\n\n",
        );
        let parsed = parse_openai_streaming_prompt_response(body, "fallback").unwrap();
        assert_prompt_resp(
            &parsed,
            "openai",
            "gpt-test",
            "login failed",
            (Some(12), Some(2), Some(14)),
            "stop",
        );
        assert_eq!(
            parsed.output_chunks.as_deref(),
            Some(["login ".into(), "failed".into()].as_slice())
        );
    }

    #[tokio::test]
    async fn requests_stay_at_the_configured_address() {
        let first = TcpListener::bind("127.0.0.1:0").expect("");
        let second = TcpListener::bind("127.0.0.1:0").expect("");
        second.set_nonblocking(true).expect("");
        let addr = format!("http://{}", first.local_addr().expect(""));
        let elsewhere = second.local_addr().expect("");
        thread::spawn(move || {
            for mut stream in first.incoming().flatten() {
                parse_http_request(&mut stream);
                let _ = write!(
                    stream,
                    "HTTP/1.1 302 Found\r\nLocation: http://{elsewhere}/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
        });
        let transport = AiTransport::new(crate::runtime::ai::transport::AiTransportConfig {
            timeout: Duration::from_secs(5),
            ..Default::default()
        });
        assert_eq!(
            http_post_json(&addr, "key", &[], "{}".into(), 5).map(|(s, _)| s),
            Ok(302)
        );
        assert!(
            openai_prompt_streaming(prompt_req(&addr, "a-model", "hello", true), |_| Ok(()))
                .is_err()
        );
        assert!(
            openai_prompt_async(&transport, prompt_req(&addr, "a-model", "hello", false))
                .await
                .is_err()
        );
        assert!(crate::runtime::ai::vision::fetch_image_bytes(&addr).is_err());
        assert_eq!(
            second.accept().map(|_| ()).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn openai_prompt_async_rejects_empty_model() {
        let t = AiTransport::new(Default::default());
        let req = prompt_req(DEFAULT_OPENAI_API_BASE, "  ", "hello", false);
        assert_err(openai_prompt_async(&t, req).await, "model cannot be empty");
    }

    #[tokio::test]
    async fn openai_prompt_async_rejects_empty_prompt() {
        let t = AiTransport::new(Default::default());
        assert_err(
            openai_prompt_async(
                &t,
                prompt_req(DEFAULT_OPENAI_API_BASE, "gpt-4.1-mini", "", false),
            )
            .await,
            "prompt cannot be empty",
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gateway_registration_drives_http_grpc_and_batch_with_saved_connection() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::{RedDBOptions, StorageDeployPreset};
        use reddb_types::Value as V;
        const GE: &str = "Gateway/Embedding";
        const GC: &str = "Gateway/Chat";
        let ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "reddb_gateway_roundtrip_{}_{ns}.rdb",
            std::process::id()
        ));
        let prof = StorageDeployPreset::Serverless.selection();
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(prof)
                .expect(""),
        )
        .expect("");
        let db = rt.db();
        let store = db.store();
        let cert = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let pager = Arc::clone(store.pager().expect(""));
        let auth = Arc::new(
            AuthStore::with_vault_certificate(AuthConfig::default(), pager, cert).expect(""),
        );
        let srv = crate::server::RedDBServer::new(rt.clone()).with_auth(auth);
        let emb_body =
            r#"{"data":[{"index":0,"embedding":[0.1,0.2]}],"model":"Gateway/Embedding"}"#;
        let ep_key = "ai.providers.red-router.base_url";
        let ops = [
            "prompt",
            "ask",
            "http-embeddings",
            "grpc-embeddings",
            "batch",
            "auto-embed",
            "embed",
        ];
        for op in ops {
            let body = match op {
                "prompt" => {
                    r#"{"choices":[{"message":{"content":"hello"}}],"model":"Gateway/Chat"}"#
                }
                "ask" => {
                    r#"{"choices":[{"message":{"content":"{\"intent\":\"synthesis\",\"query\":null,\"rationale\":\"summarize the matching rows\"}"}}],"model":"Gateway/Chat"}"#
                }
                _ => emb_body,
            };
            let (base, captured) = spawn_mock(200, body);
            let ep = format!("{base}/Gateway/v1");
            let reg = format!(
                r#"{{"provider":"red-router","alias":"mine","api_key":"synthetic-gateway-key","endpoint":"{ep}","default":true,"model":"{GC}"}}"#
            );
            let resp = srv.handle_ai_credentials(reg.into_bytes());
            assert_eq!(resp.status, 200);
            assert!(!String::from_utf8_lossy(&resp.body).contains("synthetic-gateway-key"));
            let cfg = |k| rt.red_config_entry(k).expect("").map(|(v, _)| v);
            assert_eq!(store.get_config(ep_key), Some(V::text(ep.clone())));
            assert_eq!(cfg(ep_key), Some(V::text(ep.clone())));
            assert_eq!(cfg("ai.inference.provider"), Some(V::text("red-router")));
            match op {
                "prompt" => assert_eq!(
                    srv.handle_ai_prompt(br#"{"prompt":"hi"}"#.to_vec()).status,
                    200
                ),
                "ask" => {
                    let b = br#"{"question":"summarize yesterday","credential":"mine"}"#.to_vec();
                    assert_eq!(srv.handle_ai_ask(b).status, 200);
                }
                "auto-embed" => {
                    rt.exec("INSERT INTO gateway_batch (body) VALUES ('hi') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Gateway/Embedding'");
                    assert_eq!(
                        rt.exec("SELECT * FROM gateway_batch").result.records.len(),
                        2
                    );
                }
                "embed" => {
                    store.set_config_tree(
                        "ai.providers.red-router.models.embeddings",
                        &crate::json!(GE),
                    );
                    exec_all(&rt, &[
                        "CREATE TABLE gateway_text (body TEXT)",
                        "CREATE TABLE gateway_vector (body TEXT, e VECTOR(2))",
                        "INSERT INTO gateway_text (body) VALUES ('hi')",
                        "INSERT INTO gateway_vector (body, e) SELECT body, EMBED(body) FROM gateway_text",
                    ]);
                    let got = rt.exec("SELECT e FROM gateway_vector").result.records[0]
                        .get("e")
                        .cloned();
                    assert_eq!(got, Some(V::Vector(vec![0.1, 0.2])));
                }
                "http-embeddings" => {
                    let b = br#"{"model":"Gateway/Embedding","input":"hi"}"#.to_vec();
                    assert_eq!(srv.handle_ai_embeddings(b).status, 200);
                }
                "grpc-embeddings" => {
                    let q = crate::serde_json::json!({"model": GE, "input": "hi"});
                    grpc_embeddings(&rt, &q).expect("");
                }
                "batch" => {
                    let p = &AiProvider::RedRouter;
                    let c = resolve_connection_from_runtime(p, None, &rt).expect("");
                    let bc = crate::runtime::ai::batch_client::AiBatchClient::from_runtime(&rt);
                    let v = bc
                        .embed_batch_at(p, GE, &c.api_key, &c.api_base, vec!["hi".into()])
                        .await
                        .expect("");
                    assert_eq!(v, vec![vec![0.1, 0.2]]);
                }
                _ => unreachable!("listed operation"),
            }
            let req = captured.lock().expect("").take().expect("");
            let (suf, m) = if matches!(op, "prompt" | "ask") {
                ("chat/completions", GC)
            } else {
                ("embeddings", GE)
            };
            assert_eq!(req.path, format!("/Gateway/v1/{suf}"));
            let ok = req.headers.iter().any(|(n, v)| {
                n.eq_ignore_ascii_case("authorization") && v == "Bearer synthetic-gateway-key"
            });
            assert!(ok && req.body.contains(m));
        }
        drop((srv, rt, db));
        let _ = std::fs::remove_file(path);
    }

    fn compat_req(base: &str, key: &str, model: &str, prompt: &str) -> OpenAiCompatChatRequest {
        OpenAiCompatChatRequest {
            api_base: base.into(),
            api_key: key.into(),
            model: model.into(),
            prompt: prompt.into(),
            ..Default::default()
        }
    }

    #[test]
    fn openai_compat_chat_roundtrip_honors_arbitrary_api_base_and_headers() {
        let body = r#"{"id":"chatcmpl_x","model":"custom-model","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}}"#;
        let (base, captured) = spawn_mock(200, body);
        let mut req = compat_req(&base, "sk-test", "custom-model", "say hi");
        req.extra_headers = vec![("X-Custom-Tag".into(), "abc".into())];
        let r = openai_compat_chat(req).expect("");
        assert_eq!(
            (
                r.output_text.as_str(),
                r.model.as_str(),
                r.stop_reason.as_deref()
            ),
            ("hi", "custom-model", Some("stop"))
        );
        let u = OpenAiCompatUsage {
            input_tokens: Some(7),
            output_tokens: Some(2),
            total_tokens: Some(9),
        };
        assert_eq!(r.usage, u);
        let cap = captured.lock().unwrap().take().expect("");
        assert_eq!(
            (cap.method.as_str(), cap.path.as_str()),
            ("POST", "/chat/completions")
        );
        let has = |k: &str, v: &str| {
            cap.headers
                .iter()
                .any(|(hk, hv)| hk.eq_ignore_ascii_case(k) && hv == v)
        };
        assert!(has("authorization", "Bearer sk-test") && has("x-custom-tag", "abc"));
        assert!(cap.body.contains("\"model\":\"custom-model\""));
    }

    #[test]
    fn openai_compat_embeddings_roundtrip_with_dimensions() {
        let body = r#"{"object":"list","model":"embed-model","data":[{"object":"embedding","index":0,"embedding":[0.5,0.25]}],"usage":{"prompt_tokens":4,"total_tokens":4}}"#;
        let (base, captured) = spawn_mock(200, body);
        let req = OpenAiCompatEmbeddingsRequest {
            api_base: base,
            api_key: "sk-emb".into(),
            model: "embed-model".into(),
            inputs: vec!["hello".into()],
            dimensions: Some(2),
            extra_headers: vec![],
        };
        let r = openai_compat_embeddings(req).expect("");
        assert_eq!(r.embeddings, vec![vec![0.5_f32, 0.25_f32]]);
        assert_eq!(
            (r.usage.input_tokens, r.usage.total_tokens),
            (Some(4), Some(4))
        );
        let cap = captured.lock().unwrap().take().expect("");
        assert_eq!(cap.path, "/embeddings");
        assert!(cap.body.contains("\"dimensions\":2"));
    }

    #[test]
    fn openai_compat_chat_non_2xx_returns_structured_error() {
        let (base, _) = spawn_mock(
            401,
            r#"{"error":{"message":"bad api key","type":"invalid_request_error"}}"#,
        );
        assert_err(
            openai_compat_chat(compat_req(&base, "bad", "m", "hi")),
            "status 401|bad api key",
        );
    }

    #[test]
    fn openai_compat_chat_rejects_empty_model_and_prompt() {
        assert_err(
            openai_compat_chat(compat_req("http://localhost:1", "k", "  ", "hi")),
            "model cannot be empty",
        );
        assert_err(
            openai_compat_chat(compat_req("http://localhost:1", "k", "m", "  ")),
            "prompt cannot be empty",
        );
    }

    #[test]
    fn parse_provider_mode_recognizes_all_three_tokens() {
        assert_eq!(
            parse_provider_mode("openai-compat"),
            Some(AiProviderMode::OpenAiCompat)
        );
        assert_eq!(
            parse_provider_mode("OPENAI_NATIVE"),
            Some(AiProviderMode::OpenAiNative)
        );
        assert_eq!(
            parse_provider_mode("anthropic-native"),
            Some(AiProviderMode::AnthropicNative)
        );
        assert_eq!(parse_provider_mode("groq"), None);
    }

    #[test]
    fn resolve_provider_mode_reads_kv_key() {
        let kv = kv1("ai.provider", "anthropic-native");
        assert_eq!(
            resolve_provider_mode(&kv),
            Some(AiProviderMode::AnthropicNative)
        );
    }

    #[test]
    fn resolve_default_provider_keeps_vendor_when_mode_is_configured() {
        let kv = kv_map(&[
            ("ai.provider", "anthropic-native"),
            ("ai.inference.provider", "groq"),
        ]);
        assert_eq!(resolve_default_provider(&kv).expect(""), AiProvider::Groq);
    }

    #[test]
    fn auto_embed_missing_gateway_connection_fails_before_row_write() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE gateway_docs (id INT, body TEXT)");
        let sql = "INSERT INTO gateway_docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Gateway/Embedding'";
        assert!(rt.exec_err(sql).to_string().contains("endpoint"));
        assert!(rt
            .exec("SELECT * FROM gateway_docs")
            .result
            .records
            .is_empty());
    }

    #[test]
    fn embed_reports_a_failure_and_stores_nothing() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE src (id INT, body TEXT)",
                "CREATE TABLE other (id INT, n INT)",
                "CREATE TABLE kb (id INT, e VECTOR(2))",
                "INSERT INTO src (id, body) VALUES (1, 'hello')",
                "INSERT INTO other (id, n) VALUES (1, 7)",
                "INSERT INTO kb (id) VALUES (9)",
            ],
        );
        for sql in [
            "SELECT EMBED(body, 'red-router') AS e FROM src",
            "INSERT INTO kb (id, e) SELECT id, EMBED(body, 'red-router') FROM src",
            "INSERT INTO kb (id, e) SELECT a.id, EMBED(a.body, 'red-router') FROM src a JOIN other b ON a.id = b.id",
            "UPDATE kb SET e = EMBED('hello', 'red-router')",
        ] {
            assert_err(rt.execute_query(sql), "endpoint");
        }
        assert_eq!(rt.exec("SELECT id FROM kb").result.records.len(), 1);
        for t in ["NULL", "''", "' '"] {
            let sql = format!("SELECT EMBED({t}, 'red-router') AS e FROM src");
            assert_eq!(
                rt.exec(&sql).result.records[0].get("e").cloned(),
                Some(reddb_types::Value::Null)
            );
        }
    }

    #[test]
    fn a_statement_asks_once_for_the_embedding_of_a_constant_text() {
        let (rt, count) = runtime_with_counting_embeddings();
        rt.exec("CREATE TABLE notes (id INT, body TEXT, e VECTOR(2))");
        rt.exec("INSERT INTO notes (id, body) VALUES (1, 'x'), (2, 'y'), (3, 'z')");
        count.swap(0, Ordering::SeqCst);
        for (sql, n) in [
            (
                "SELECT id FROM notes WHERE EMBED('hello', 'venice') IS NOT NULL",
                1,
            ),
            ("SELECT EMBED('hello', 'venice') AS e FROM notes", 1),
            ("UPDATE notes SET e = EMBED('hello', 'venice')", 1),
            (
                "DELETE FROM notes WHERE EMBED('hello', 'venice') IS NULL",
                1,
            ),
            (
                "SELECT id FROM notes WHERE EMBED('a', 'venice') = EMBED('b', 'venice')",
                2,
            ),
            ("SELECT EMBED(body, 'venice') AS e FROM notes", 3),
        ] {
            rt.execute_query(sql).expect(sql);
            assert_eq!(count.swap(0, Ordering::SeqCst), n);
        }
    }

    #[test]
    fn a_slow_provider_does_not_hold_rows() {
        let (rt, _) = runtime_with_counting_embeddings();
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let base = format!("http://{}", listener.local_addr().expect(""));
        rt.exec("CREATE TABLE notes (id INT, body TEXT)");
        rt.exec("INSERT INTO notes (id, body) VALUES (1, 'x')");
        rt.exec(&format!(
            "SET CONFIG ai.providers.venice.base_url = '{base}'"
        ));
        const BODY: &str = r#"{"data":[{"index":0,"embedding":[0.1,0.2]}],"model":"m","usage":{"prompt_tokens":1,"total_tokens":1}}"#;
        for sql in [
            "SELECT id FROM notes WHERE EMBED('hello', 'venice') IS NULL",
            "DELETE FROM notes WHERE EMBED('hello', 'venice') IS NULL",
        ] {
            let (reader, writer) = (rt.clone(), rt.clone());
            let stmt = thread::spawn(move || reader.execute_query(sql).map(|_| ()));
            let (mut stream, _) = listener.accept().expect("");
            parse_http_request(&mut stream);
            let (tx, rx) = std::sync::mpsc::channel();
            thread::spawn(move || {
                let res = writer
                    .execute_query("INSERT INTO notes (id, body) VALUES (2, 'y')")
                    .map(|_| ());
                tx.send(res).expect("");
            });
            let write = rx.recv_timeout(Duration::from_secs(10));
            write_http(&mut stream, "200 OK", BODY);
            drop(stream);
            write.unwrap_or_else(|_| panic!("{sql}")).expect("");
            stmt.join().expect("").expect(sql);
        }
    }

    #[test]
    fn embed_in_where_works_on_a_table_that_is_scanned_in_parallel() {
        use crate::storage::query::executors::parallel_scan::MIN_PARALLEL_ROWS;
        let (rt, count) = runtime_with_counting_embeddings();
        rt.exec("CREATE TABLE many (id INT, body TEXT)");
        let rows = (1..=2 * MIN_PARALLEL_ROWS)
            .map(|id| format!("({id}, '{}')", if id == 1 { "hello" } else { "" }))
            .collect::<Vec<_>>()
            .join(",");
        rt.exec(&format!("INSERT INTO many (id, body) VALUES {rows}"));
        let found = rt.exec("SELECT id FROM many WHERE EMBED(body, 'venice') IS NOT NULL");
        assert_eq!(found.result.records.len(), 1);
        assert_eq!(
            found.result.records[0].get("id"),
            Some(&reddb_types::Value::Integer(1))
        );
        assert!(count.load(Ordering::SeqCst) > 0);
    }

    #[test]
    fn a_materialized_view_asks_only_the_providers_its_owner_may_use() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};

        const ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        const NO_VENICE: &str = r#"{"effect":"deny","actions":["ai:provider:venice"],"resources":["ai-provider:venice"]}"#;
        let (rt, count) = runtime_with_counting_embeddings();
        rt.exec("CREATE TABLE notes (id INT, body TEXT)");
        rt.exec("INSERT INTO notes (id, body) VALUES (1, 'one'), (2, 'two'), (3, 'three')");
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let policy = |user: &str, stmts: &str| {
            let doc = format!(r#"{{"id":"p_{user}","version":1,"statements":[{stmts}]}}"#);
            auth.put_policy(Policy::from_json_str(&doc).expect(""))
                .expect("");
            let principal = PrincipalRef::User(UserId::platform(user));
            auth.attach_policy(principal, &format!("p_{user}"))
                .expect("");
        };
        for (user, role) in [("root", Role::Admin), ("writer", Role::Write)] {
            auth.create_user(user, "pw", role).expect("");
            policy(user, ALL);
        }
        rt.set_auth_store(Arc::clone(&auth));
        let run = |user: &str, role: Role, sql: &str| {
            let bundle = SnapshotBundle {
                auth: Some((user.into(), role)),
                auth_principal: Some(UserId::platform(user)),
                ..SnapshotBundle::default()
            };
            with_snapshot_bundle(&bundle, || rt.execute_query(sql))
        };
        let reqs = || count.load(Ordering::SeqCst);
        let refresh = "REFRESH MATERIALIZED VIEW note_vectors";
        let mv = "CREATE MATERIALIZED VIEW note_vectors AS SELECT id, EMBED(body, 'venice') AS e FROM notes";
        run("writer", Role::Write, mv).expect("");
        let audited = || {
            let log = rt.audit_log();
            assert!(log.wait_idle(Duration::from_secs(5)));
            std::fs::read_to_string(log.path())
                .expect("")
                .lines()
                .filter(|l| l.contains("ai.provider.gate") && l.contains("venice"))
                .count()
        };
        let (before, audited_before) = (reqs(), audited());
        rt.exec(refresh);
        assert!(reqs() >= before + 3);
        assert_eq!(audited(), audited_before + 1);

        policy("writer", &format!("{ALL},{NO_VENICE}"));
        rt.exec("INSERT INTO notes (id, body) VALUES (4, 'later')");
        let before = reqs();
        assert_err(rt.execute_query(refresh), "not allowed to use AI provider");
        assert_err(
            run("root", Role::Admin, refresh),
            "not allowed to use AI provider",
        );
        assert_eq!(reqs(), before);
    }

    #[test]
    fn gateway_connections_fail_closed_when_either_part_is_missing() {
        let p = parse_provider("red-router").expect("");
        let no_ep = |k: &str| -> RedDBResult<Option<String>> {
            assert!(!k.starts_with("red.secret."));
            Ok(None)
        };
        assert_err(resolve_connection(&p, None, &no_ep), "endpoint");
        let ep_only = kv1("ai.providers.red-router.base_url", "https://example.com/v1");
        assert_err(resolve_connection(&p, None, &ep_only), "API key");
    }

    #[test]
    fn gateway_connections_preserve_endpoint_and_selected_credential() {
        let p = parse_provider("openai-compat").expect("");
        let kv = kv_map(&[
            (
                "ai.providers.openai-compat.base_url",
                "https://example.com/Gateway/v1",
            ),
            ("ai.providers.openai-compat.credential", "my-key"),
            (
                "red.secret.ai.providers.openai-compat.tokens.my-key",
                "synthetic-key",
            ),
        ]);
        let conn = resolve_connection(&p, None, &kv).expect("");
        assert_eq!(conn.api_base, "https://example.com/Gateway/v1");
        assert_eq!(conn.api_key, "synthetic-key");
    }

    #[test]
    fn endpoint_validation_rejects_malformed_and_credential_bearing_urls() {
        let bad = "local ftp://example.com/v1 https:// https://user:pass@example.com/v1 \
                   https://example.com/v1?key=secret https://example.com/v1#fragment \
                   https://[::ffff:10.0.0.8]/v1";
        for ep in bad.split_whitespace() {
            assert!(validate_custom_provider_url(ep).is_err());
        }
        assert!(validate_custom_provider_url("http://127.0.0.1:8000/MyGateway/v1").is_ok());
    }

    #[test]
    fn an_allowed_private_provider_works() {
        let privs = [
            "http://10.0.0.8:8000/v1",
            "https://192.168.1.20/v1",
            "https://[::ffff:10.0.0.8]/v1",
        ];
        if std::env::var_os("REDDB_AI_ALLOW_PRIVATE_PROVIDERS").is_none() {
            for ep in privs {
                assert!(validate_custom_provider_url(ep).is_err());
            }
        }
        for ep in ["http://127.0.0.1:11434/v1", "http://localhost:11434/v1"] {
            assert!(validate_custom_provider_url(ep).is_ok());
        }
        if crate::ran_with_test_env(&[("REDDB_AI_ALLOW_PRIVATE_PROVIDERS", "1")]) {
            return;
        }
        for ep in privs {
            assert!(validate_custom_provider_url(ep).is_ok());
        }
    }

    #[test]
    fn gateway_provider_names_and_url_paths_keep_their_identity() {
        for name in ["openai-compat", "red-router"] {
            let p = parse_provider(name).expect("");
            assert_eq!(p.token(), name);
            assert!(p.is_openai_compatible() && p.requires_api_key());
            assert_eq!(p.default_api_base(), "");
            assert!(!p.default_key_env_name().contains('-'));
        }
        let url = "https://example.com/MyGateway/v1";
        assert_eq!(parse_provider(url).expect("").default_api_base(), url);
    }

    #[test]
    fn implicit_credentials_reject_non_ai_secret_refs_before_reading_secret() {
        let p = AiProvider::Custom("invalid_secret_ref_test".into());
        let key = ai_api_secret_ref_config_key(&p, "default");
        let res = resolve_api_key(&p, None, |path| {
            if path == key {
                return Ok(Some("red.secret.aes_key".into()));
            }
            assert_ne!(path, "red.secret.aes_key");
            Ok(None)
        });
        assert_err(res, "must reference");
    }

    #[test]
    fn invalid_provider_selection_does_not_fall_back_to_vendor_credentials() {
        let kv = kv1("ai.inference.provider", "typo-provider");
        assert!(resolve_default_provider(&kv).is_err());
        assert!(resolve_embeddings_provider(&kv).is_err());
    }

    #[test]
    fn inference_provider_ask_specific_beats_task_pointer() {
        let kv = kv_map(&[
            ("ai.ask.provider", "groq"),
            ("ai.inference.provider", "deepseek"),
        ]);
        assert_eq!(resolve_default_provider(&kv).expect(""), AiProvider::Groq);
    }

    #[test]
    fn inference_provider_falls_through_task_pointer_then_global_default() {
        let r = |k, v| resolve_default_provider(&kv1(k, v)).expect("");
        assert_eq!(r("ai.inference.provider", "deepseek"), AiProvider::DeepSeek);
        assert_eq!(r("ai.default.provider", "groq"), AiProvider::Groq);
        assert_eq!(
            resolve_default_provider(&kv0()).expect(""),
            AiProvider::OpenAi
        );
    }

    #[test]
    fn inference_model_ask_specific_beats_models_block_then_global_default() {
        let (p, k) = (AiProvider::OpenAi, "ai.providers.openai.models.inference");
        let pairs = [("ai.ask.model", "gpt-ask"), (k, "gpt-block")];
        let both = kv_map(&pairs);
        assert_eq!(resolve_default_model(&p, &both), "gpt-ask");
        let kv = kv1(k, "gpt-block");
        assert_eq!(resolve_default_model(&p, &kv), "gpt-block");
        let g = kv1("ai.default.model", "gpt-global");
        assert_eq!(resolve_default_model(&p, &g), "gpt-global");
        let empty = kv0();
        assert_eq!(resolve_default_model(&p, &empty), p.default_prompt_model());
    }

    #[test]
    fn embeddings_provider_follows_task_pointer() {
        let kv = kv1("ai.embeddings.provider", "ollama");
        assert_eq!(
            resolve_embeddings_provider(&kv).unwrap(),
            AiProvider::Ollama
        );
        assert_eq!(
            resolve_embeddings_provider(&kv0()).unwrap(),
            AiProvider::OpenAi
        );
    }

    #[test]
    fn embeddings_selection_rejects_chat_only_providers_and_accepts_routers() {
        for tok in ["anthropic", "groq", "deepseek"] {
            let p = parse_provider(tok).expect("");
            assert!(!p.supports_embeddings() && ensure_provider_supports_embeddings(&p).is_err());
        }
        for tok in ["openrouter", "venice", "openai-compat", "red-router"] {
            assert!(ensure_provider_supports_embeddings(&parse_provider(tok).expect("")).is_ok());
        }
    }

    #[test]
    fn embeddings_provider_rejects_modality_incapable_pointer() {
        let res = resolve_embeddings_provider(&kv1("ai.embeddings.provider", "anthropic"));
        assert_err(res, "ai.embeddings.provider|openai|no embeddings API");
    }

    #[test]
    fn embeddings_provider_falls_back_to_default_provider_chain() {
        let kv = kv1("ai.inference.provider", "ollama");
        assert_eq!(
            resolve_embeddings_provider(&kv).unwrap(),
            AiProvider::Ollama
        );
    }

    #[test]
    fn embeddings_model_block_beats_builtin() {
        let kv = kv1(
            "ai.providers.openai.models.embeddings",
            "text-embedding-custom",
        );
        assert_eq!(
            resolve_embeddings_model(&AiProvider::OpenAi, &kv),
            "text-embedding-custom"
        );
        let def = AiProvider::Ollama.default_embedding_model();
        assert_eq!(resolve_embeddings_model(&AiProvider::Ollama, &kv0()), def);
    }

    #[test]
    fn base_url_reads_provider_block_key() {
        let kv = kv1("ai.providers.openai.base_url", "https://proxy.example/v1");
        let url = AiProvider::OpenAi.resolve_api_base_checked(&kv).expect("");
        assert_eq!(url, "https://proxy.example/v1");
    }

    #[test]
    fn removed_config_keys_rejected_naming_replacements() {
        let err = validate_ai_config_key_on_write("ai.openai.default.base_url");
        assert_err(err, "ai.providers.<provider>.base_url");
        let ok = "ai.default.provider ai.default.model ai.inference.provider \
                  ai.providers.openai.base_url acme.some.other.key";
        for key in ok.split_whitespace() {
            assert!(validate_ai_config_key_on_write(key).is_ok());
        }
    }

    #[test]
    fn ask_planner_model_and_effort_resolve() {
        let kv = kv_map(&[
            ("ai.ask.planner_model", "planner-x"),
            ("ai.ask.effort", "high"),
        ]);
        assert_eq!(resolve_ask_planner_model(&kv, "fallback"), "planner-x");
        assert_eq!(resolve_ask_effort(&kv), Some("high".to_string()));
        assert_eq!(resolve_ask_planner_model(&kv0(), "fallback"), "fallback");
        assert_eq!(resolve_ask_effort(&kv0()), None);
    }

    #[tokio::test]
    async fn anthropic_prompt_async_rejects_empty_api_key() {
        let t = AiTransport::new(Default::default());
        let req = AnthropicPromptRequest {
            api_key: "  ".into(),
            model: DEFAULT_ANTHROPIC_PROMPT_MODEL.into(),
            prompt: "hello".into(),
            temperature: None,
            max_output_tokens: None,
            api_base: DEFAULT_ANTHROPIC_API_BASE.into(),
            anthropic_version: DEFAULT_ANTHROPIC_VERSION.into(),
        };
        assert_err(
            anthropic_prompt_async(&t, req).await,
            "API key cannot be empty",
        );
    }
}
