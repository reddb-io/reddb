//! External AI provider integration primitives.
//!
//! This module currently supports OpenAI embeddings and is intended to be
//! consumed by server handlers and future query/runtime integrations.

use std::io::BufRead;
use std::time::Duration;

use crate::json::{parse_json, Value as JsonValue};
use crate::{RedDBError, RedDBResult};

/// Shared HTTP helper for every outbound AI provider call. Centralises
/// the ureq 3.x builder and error conversion. Returns
/// `(status, body)` even on 4xx/5xx (via
/// `http_status_as_error(false)`) so callers can format a
/// provider-specific error without re-plumbing the 3.x error enum.
fn http_post_json(
    url: &str,
    api_key: &str,
    extra_headers: &[(&str, &str)],
    payload: String,
    read_timeout_secs: u64,
) -> Result<(u16, String), String> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(10)))
        .timeout_send_request(Some(Duration::from_secs(30)))
        .timeout_recv_response(Some(Duration::from_secs(read_timeout_secs)))
        .timeout_recv_body(Some(Duration::from_secs(read_timeout_secs)))
        .http_status_as_error(false)
        .build()
        .into();

    let mut req = agent
        .post(url)
        .header("Content-Type", "application/json")
        .header("Accept", "application/json");
    for (k, v) in extra_headers {
        req = req.header(*k, *v);
    }
    let trimmed_key = api_key.trim();
    if !trimmed_key.is_empty() {
        req = req.header("Authorization", &format!("Bearer {}", trimmed_key));
    }

    match req.send(payload) {
        Ok(mut resp) => {
            let status = resp.status().as_u16();
            let body = resp
                .body_mut()
                .read_to_string()
                .map_err(|err| format!("failed to read response body: {err}"))?;
            Ok((status, body))
        }
        Err(err) => Err(format!("{err}")),
    }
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

/// Provider-neutral chat message used by agentic ASK calls.
///
/// Tool calls and results stay structured across rounds instead of being
/// flattened into prompt text. Provider adapters translate this transcript to
/// their native wire format.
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

/// Model-independent request consumed by the OpenAI and Anthropic adapters.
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

fn post_json_checked(
    url: &str,
    api_key: &str,
    extra_headers: &[(&str, &str)],
    payload: String,
    timeout_secs: u64,
    transport_label: &str,
    failure_label: &str,
    fallback_raw_body: bool,
) -> RedDBResult<String> {
    let (status, body) = http_post_json(url, api_key, extra_headers, payload, timeout_secs)
        .map_err(|err| RedDBError::Query(format!("{transport_label}: {err}")))?;
    if !(200..300).contains(&status) {
        let message = provider_error_message(&body).unwrap_or_else(|| {
            if fallback_raw_body && !body.trim().is_empty() {
                body.clone()
            } else {
                failure_label.to_string()
            }
        });
        return Err(query_error!("{failure_label} (status {status}): {message}"));
    }
    Ok(body)
}

#[deprecated(
    since = "1.0.0",
    note = "use AiBatchClient::embed_batch for embeddings or openai_embeddings_async with AiTransport when token usage metadata is required"
)]
pub fn openai_embeddings(request: OpenAiEmbeddingRequest) -> RedDBResult<OpenAiEmbeddingResponse> {
    if request.model.trim().is_empty() {
        return Err(RedDBError::Query(
            "OpenAI embedding model cannot be empty".to_string(),
        ));
    }
    if request.inputs.is_empty() {
        return Err(RedDBError::Query(
            "at least one input is required for embeddings".to_string(),
        ));
    }
    let url = format!("{}/embeddings", request.api_base.trim_end_matches('/'));
    let payload =
        build_openai_embedding_payload(&request.model, &request.inputs, request.dimensions);
    let body = post_json_checked(
        &url,
        &request.api_key,
        &[],
        payload,
        90,
        "OpenAI transport error",
        "OpenAI embeddings request failed",
        false,
    )?;
    parse_openai_embedding_response(&body)
}

#[deprecated(since = "1.0.0", note = "use openai_prompt_async with AiTransport")]
pub fn openai_prompt(request: OpenAiPromptRequest) -> RedDBResult<AiPromptResponse> {
    if request.model.trim().is_empty() {
        return Err(RedDBError::Query(
            "OpenAI prompt model cannot be empty".to_string(),
        ));
    }
    if request.prompt.trim().is_empty() {
        return Err(RedDBError::Query("prompt cannot be empty".to_string()));
    }
    let url = format!(
        "{}/chat/completions",
        request.api_base.trim_end_matches('/')
    );
    let payload = build_openai_prompt_payload(
        &request.model,
        &request.prompt,
        request.temperature,
        request.seed,
        request.max_output_tokens,
        false,
    );
    let body = post_json_checked(
        &url,
        &request.api_key,
        &[],
        payload,
        120,
        "OpenAI transport error",
        "OpenAI prompt request failed",
        false,
    )?;
    parse_openai_prompt_response(&body, &request.model)
}

#[deprecated(since = "1.0.0", note = "use anthropic_prompt_async with AiTransport")]
pub fn anthropic_prompt(request: AnthropicPromptRequest) -> RedDBResult<AiPromptResponse> {
    reject_query_if!(
        request.api_key.trim().is_empty(),
        "Anthropic API key cannot be empty"
    );
    reject_query_if!(
        request.model.trim().is_empty(),
        "Anthropic model cannot be empty"
    );
    reject_query_if!(request.prompt.trim().is_empty(), "prompt cannot be empty");
    let url = format!("{}/messages", request.api_base.trim_end_matches('/'));
    let payload = build_anthropic_prompt_payload(
        &request.model,
        &request.prompt,
        request.temperature,
        request.max_output_tokens,
    );
    let extra = [
        ("x-api-key", request.api_key.as_str()),
        ("anthropic-version", request.anthropic_version.as_str()),
    ];
    let body = post_json_checked(
        &url,
        "",
        &extra,
        payload,
        120,
        "Anthropic transport error",
        "Anthropic prompt request failed",
        false,
    )?;
    parse_anthropic_prompt_response(&body, &request.model)
}

/// Async OpenAI-compatible embeddings via [`AiTransport`].
///
/// Uses the transport's connection pool and retry policy (429/5xx backoff)
/// instead of the deprecated one-shot blocking path.
pub async fn openai_embeddings_async(
    transport: &crate::runtime::ai::transport::AiTransport,
    request: OpenAiEmbeddingRequest,
) -> RedDBResult<OpenAiEmbeddingResponse> {
    reject_query_if!(
        request.model.trim().is_empty(),
        "OpenAI embedding model cannot be empty"
    );
    reject_query_if!(
        request.inputs.is_empty(),
        "at least one input is required for embeddings"
    );

    let url = format!("{}/embeddings", request.api_base.trim_end_matches('/'));
    let payload =
        build_openai_embedding_payload(&request.model, &request.inputs, request.dimensions);
    let mut http_req =
        crate::runtime::ai::transport::AiHttpRequest::post_json("openai-compatible", url, payload);
    let trimmed_key = request.api_key.trim();
    if !trimmed_key.is_empty() {
        http_req = http_req.header("authorization", format!("Bearer {}", trimmed_key));
    }

    let response = transport
        .request(http_req)
        .await
        .map_err(|e| RedDBError::Query(e.to_string()))?;

    parse_openai_embedding_response(&response.body)
}

/// Async OpenAI chat-completion prompt via [`AiTransport`].
///
/// Uses the transport's connection pool and retry policy (429/5xx backoff)
/// instead of the deprecated one-shot blocking path.
pub async fn openai_prompt_async(
    transport: &crate::runtime::ai::transport::AiTransport,
    request: OpenAiPromptRequest,
) -> RedDBResult<AiPromptResponse> {
    reject_query_if!(
        request.model.trim().is_empty(),
        "OpenAI prompt model cannot be empty"
    );
    reject_query_if!(request.prompt.trim().is_empty(), "prompt cannot be empty");

    let url = format!(
        "{}/chat/completions",
        request.api_base.trim_end_matches('/')
    );
    let payload = build_openai_prompt_payload(
        &request.model,
        &request.prompt,
        request.temperature,
        request.seed,
        request.max_output_tokens,
        request.stream,
    );
    let http_req = crate::runtime::ai::transport::AiHttpRequest::post_json("openai", url, payload)
        .model(request.model.clone())
        .header("authorization", format!("Bearer {}", request.api_key));

    let response = transport
        .request(http_req)
        .await
        .map_err(|e| RedDBError::Query(e.to_string()))?;

    if request.stream {
        parse_openai_streaming_prompt_response(&response.body, &request.model)
    } else {
        parse_openai_prompt_response(&response.body, &request.model)
    }
}

/// Async OpenAI-compatible chat with native function tools.
pub async fn openai_chat_async(
    transport: &crate::runtime::ai::transport::AiTransport,
    request: OpenAiChatRequest,
) -> RedDBResult<AiChatResponse> {
    validate_chat_request(&request.model, &request.chat)?;
    let url = format!(
        "{}/chat/completions",
        request.api_base.trim_end_matches('/')
    );
    let payload = build_openai_chat_payload(&request.model, &request.chat);
    let http_req = crate::runtime::ai::transport::AiHttpRequest::post_json("openai", url, payload)
        .model(request.model.clone())
        .header("authorization", format!("Bearer {}", request.api_key));

    let response = transport
        .request(http_req)
        .await
        .map_err(|err| RedDBError::Query(err.to_string()))?;
    parse_openai_chat_response(&response.body, &request.model)
}

/// Blocking OpenAI-compatible streaming prompt.
///
/// This is used by the socket-level `ASK ... STREAM` path so each provider
/// `delta.content` can be forwarded to the HTTP client before the provider
/// body has completed.
pub fn openai_prompt_streaming(
    request: OpenAiPromptRequest,
    mut on_chunk: impl FnMut(&str) -> RedDBResult<()>,
) -> RedDBResult<AiPromptResponse> {
    reject_query_if!(
        request.model.trim().is_empty(),
        "OpenAI prompt model cannot be empty"
    );
    reject_query_if!(request.prompt.trim().is_empty(), "prompt cannot be empty");

    let url = format!(
        "{}/chat/completions",
        request.api_base.trim_end_matches('/')
    );
    let payload = build_openai_prompt_payload(
        &request.model,
        &request.prompt,
        request.temperature,
        request.seed,
        request.max_output_tokens,
        true,
    );

    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(10)))
        .timeout_send_request(Some(Duration::from_secs(30)))
        .timeout_recv_response(Some(Duration::from_secs(120)))
        .timeout_recv_body(Some(Duration::from_secs(120)))
        .http_status_as_error(false)
        .build()
        .into();

    let mut req = agent
        .post(&url)
        .header("content-type", "application/json")
        .header("accept", "text/event-stream");
    let trimmed_key = request.api_key.trim();
    if !trimmed_key.is_empty() {
        req = req.header("authorization", &format!("Bearer {}", trimmed_key));
    }

    let mut response = req
        .send(payload)
        .map_err(|err| RedDBError::Query(format!("OpenAI transport error: {err}")))?;
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        let body = response
            .body_mut()
            .read_to_string()
            .unwrap_or_else(|err| format!("failed to read response body: {err}"));
        let message = openai_error_message(&body)
            .unwrap_or_else(|| "OpenAI prompt request failed".to_string());
        return Err(query_error!(
            "OpenAI prompt request failed (status {status}): {message}"
        ));
    }

    let mut model = request.model;
    let mut chunks = Vec::new();
    let mut prompt_tokens = None;
    let mut completion_tokens = None;
    let mut total_tokens = None;
    let mut stop_reason = None;

    let mut reader = std::io::BufReader::new(response.body_mut().as_reader());
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader.read_line(&mut line).map_err(|err| {
            RedDBError::Query(format!("failed to read OpenAI streaming response: {err}"))
        })?;
        if read == 0 {
            break;
        }

        let trimmed = line.trim();
        let Some(data) = trimmed.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        if data == "[DONE]" {
            break;
        }

        let parsed = parse_json(data).map_err(|err| {
            RedDBError::Query(format!(
                "invalid OpenAI streaming prompt JSON response: {err}"
            ))
        })?;
        let json = JsonValue::from(parsed);
        if let Some(value) = json.get("model").and_then(JsonValue::as_str) {
            model = value.to_string();
        }
        if let Some(usage) = json.get("usage") {
            prompt_tokens = usage
                .get("prompt_tokens")
                .and_then(JsonValue::as_i64)
                .and_then(|value| u64::try_from(value).ok())
                .or(prompt_tokens);
            completion_tokens = usage
                .get("completion_tokens")
                .and_then(JsonValue::as_i64)
                .and_then(|value| u64::try_from(value).ok())
                .or(completion_tokens);
            total_tokens = usage
                .get("total_tokens")
                .and_then(JsonValue::as_i64)
                .and_then(|value| u64::try_from(value).ok())
                .or(total_tokens);
        }

        let Some(choices) = json.get("choices").and_then(JsonValue::as_array) else {
            continue;
        };
        let Some(first_choice) = choices.first() else {
            continue;
        };
        if let Some(reason) = first_choice
            .get("finish_reason")
            .and_then(JsonValue::as_str)
        {
            stop_reason = Some(reason.to_string());
        }
        if let Some(text) = first_choice
            .get("delta")
            .and_then(|delta| delta.get("content"))
            .and_then(JsonValue::as_str)
        {
            if !text.is_empty() {
                on_chunk(text)?;
                chunks.push(text.to_string());
            }
        }
    }

    reject_query_if!(
        chunks.is_empty(),
        "OpenAI streaming prompt response missing text content"
    );

    let output_text = chunks.concat();
    let total_tokens = total_tokens.or_else(|| match (prompt_tokens, completion_tokens) {
        (Some(prompt), Some(completion)) => Some(prompt.saturating_add(completion)),
        _ => None,
    });

    Ok(AiPromptResponse {
        provider: "openai",
        model,
        output_text,
        output_chunks: Some(chunks),
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason,
    })
}

/// Async Anthropic messages-API prompt via [`AiTransport`].
///
/// Uses the transport's connection pool and retry policy (429/5xx backoff)
/// instead of the deprecated one-shot blocking path.
pub async fn anthropic_prompt_async(
    transport: &crate::runtime::ai::transport::AiTransport,
    request: AnthropicPromptRequest,
) -> RedDBResult<AiPromptResponse> {
    reject_query_if!(
        request.api_key.trim().is_empty(),
        "Anthropic API key cannot be empty"
    );
    reject_query_if!(
        request.model.trim().is_empty(),
        "Anthropic model cannot be empty"
    );
    reject_query_if!(request.prompt.trim().is_empty(), "prompt cannot be empty");

    let url = format!("{}/messages", request.api_base.trim_end_matches('/'));
    let payload = build_anthropic_prompt_payload(
        &request.model,
        &request.prompt,
        request.temperature,
        request.max_output_tokens,
    );
    let http_req =
        crate::runtime::ai::transport::AiHttpRequest::post_json("anthropic", url, payload)
            .model(request.model.clone())
            .header("x-api-key", request.api_key)
            .header("anthropic-version", request.anthropic_version);

    let response = transport
        .request(http_req)
        .await
        .map_err(|e| RedDBError::Query(e.to_string()))?;

    parse_anthropic_prompt_response(&response.body, &request.model)
}

/// Async Anthropic messages call with native tools.
pub async fn anthropic_chat_async(
    transport: &crate::runtime::ai::transport::AiTransport,
    request: AnthropicChatRequest,
) -> RedDBResult<AiChatResponse> {
    reject_query_if!(
        request.api_key.trim().is_empty(),
        "Anthropic API key cannot be empty"
    );
    validate_chat_request(&request.model, &request.chat)?;
    let url = format!("{}/messages", request.api_base.trim_end_matches('/'));
    let payload = build_anthropic_chat_payload(&request.model, &request.chat);
    let http_req =
        crate::runtime::ai::transport::AiHttpRequest::post_json("anthropic", url, payload)
            .model(request.model.clone())
            .header("x-api-key", request.api_key)
            .header("anthropic-version", request.anthropic_version);

    let response = transport
        .request(http_req)
        .await
        .map_err(|err| RedDBError::Query(err.to_string()))?;
    parse_anthropic_chat_response(&response.body, &request.model)
}

/// Build an OpenAI-compatible embedding request payload.
pub(crate) fn build_embedding_payload(model: &str, inputs: &[String]) -> String {
    build_openai_embedding_payload(model, inputs, None)
}

/// Parse an OpenAI-compatible embedding response, returning only the vectors.
pub(crate) fn parse_embedding_vectors(body: &str) -> Result<Vec<Vec<f32>>, String> {
    parse_openai_embedding_response(body)
        .map(|r| r.embeddings)
        .map_err(|e| e.to_string())
}

pub(crate) fn parse_embedding_response(body: &str) -> Result<OpenAiEmbeddingResponse, String> {
    parse_openai_embedding_response(body).map_err(|e| e.to_string())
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
    let JsonValue::Object(mut object) = crate::json!({
        "model": model,
        "encoding_format": "float",
    }) else {
        unreachable!()
    };
    object.insert("input".to_string(), input);
    if let Some(dimensions) = dimensions {
        object.insert(
            "dimensions".to_string(),
            JsonValue::Number(dimensions as f64),
        );
    }
    JsonValue::Object(object).to_string_compact()
}

fn openai_error_message(body: &str) -> Option<String> {
    provider_error_message(body)
}

fn anthropic_error_message(body: &str) -> Option<String> {
    provider_error_message(body)
}

fn provider_error_message(body: &str) -> Option<String> {
    let parsed = parse_json(body).ok().map(JsonValue::from)?;
    let error = parsed.get("error")?;
    if let Some(message) = error.get("message").and_then(JsonValue::as_str) {
        let trimmed = message.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    None
}

fn validate_chat_request(model: &str, request: &AiChatRequest) -> RedDBResult<()> {
    reject_query_if!(model.trim().is_empty(), "chat model cannot be empty");
    reject_query_if!(
        request.messages.is_empty(),
        "chat requires at least one message"
    );
    for tool in &request.tools {
        reject_query_if!(
            tool.name.trim().is_empty(),
            "chat tool name cannot be empty"
        );
        reject_query_if!(
            tool.input_schema.as_object().is_none(),
            "chat tool `{}` input schema must be an object",
            tool.name
        );
    }
    Ok(())
}

fn openai_tool_call_json(call: &AiToolCall) -> JsonValue {
    let arguments = call.arguments.to_string_compact();
    crate::json!({
        "id": call.id,
        "type": "function",
        "function": crate::json!({ "name": call.name, "arguments": arguments }),
    })
}

fn build_openai_chat_payload(model: &str, request: &AiChatRequest) -> String {
    let messages: Vec<JsonValue> = request
        .messages
        .iter()
        .map(|message| match message {
            AiChatMessage::System(content) => {
                crate::json!({ "role": "system", "content": content })
            }
            AiChatMessage::User(content) => crate::json!({ "role": "user", "content": content }),
            AiChatMessage::Assistant {
                content,
                tool_calls,
            } => {
                let JsonValue::Object(mut item) =
                    crate::json!({ "role": "assistant", "content": content })
                else {
                    unreachable!()
                };
                if !tool_calls.is_empty() {
                    item.insert(
                        "tool_calls".to_string(),
                        JsonValue::Array(tool_calls.iter().map(openai_tool_call_json).collect()),
                    );
                }
                JsonValue::Object(item)
            }
            AiChatMessage::ToolResult {
                call_id, content, ..
            } => {
                crate::json!({ "role": "tool", "tool_call_id": call_id, "content": content })
            }
        })
        .collect();

    let JsonValue::Object(mut object) = crate::json!({ "model": model }) else {
        unreachable!()
    };
    object.insert("messages".to_string(), JsonValue::Array(messages));
    if !request.tools.is_empty() {
        let tools = request
            .tools
            .iter()
            .map(|tool| {
                crate::json!({
                    "type": "function",
                    "function": crate::json!({
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": tool.input_schema,
                    }),
                })
            })
            .collect();
        object.insert("tools".to_string(), JsonValue::Array(tools));
        object.insert(
            "tool_choice".to_string(),
            JsonValue::String("auto".to_string()),
        );
    }
    if let Some(temperature) = request.temperature {
        object.insert(
            "temperature".to_string(),
            JsonValue::Number(temperature as f64),
        );
    }
    if let Some(seed) = request.seed {
        object.insert("seed".to_string(), JsonValue::Number(seed as f64));
    }
    if let Some(max_output_tokens) = request.max_output_tokens {
        object.insert(
            "max_tokens".to_string(),
            JsonValue::Number(max_output_tokens as f64),
        );
    }
    JsonValue::Object(object).to_string_compact()
}

fn anthropic_text_block(text: &str) -> JsonValue {
    crate::json!({ "type": "text", "text": text })
}

fn build_anthropic_chat_payload(model: &str, request: &AiChatRequest) -> String {
    let JsonValue::Object(mut object) = crate::json!({
        "model": model,
        "max_tokens": request.max_output_tokens.unwrap_or(512),
    }) else {
        unreachable!()
    };
    let systems: Vec<&str> = request
        .messages
        .iter()
        .filter_map(|m| match m {
            AiChatMessage::System(content) => Some(content.as_str()),
            _ => None,
        })
        .collect();
    if !systems.is_empty() {
        object.insert(
            "system".to_string(),
            JsonValue::String(systems.join("\n\n")),
        );
    }

    let messages: Vec<JsonValue> = request
        .messages
        .iter()
        .filter_map(|message| match message {
            AiChatMessage::System(_) => None,
            AiChatMessage::User(content) => {
                Some(crate::json!({ "role": "user", "content": content }))
            }
            AiChatMessage::Assistant {
                content,
                tool_calls,
            } => {
                let mut blocks = Vec::new();
                if let Some(text) = content.as_deref().filter(|v| !v.is_empty()) {
                    blocks.push(anthropic_text_block(text));
                }
                for call in tool_calls {
                    blocks.push(crate::json!({
                        "type": "tool_use",
                        "id": call.id,
                        "name": call.name,
                        "input": call.arguments,
                    }));
                }
                let JsonValue::Object(mut item) = crate::json!({ "role": "assistant" }) else {
                    unreachable!()
                };
                item.insert("content".to_string(), JsonValue::Array(blocks));
                Some(JsonValue::Object(item))
            }
            AiChatMessage::ToolResult {
                call_id, content, ..
            } => Some(crate::json!({
                "role": "user",
                "content": vec![crate::json!({
                    "type": "tool_result",
                    "tool_use_id": call_id,
                    "content": content,
                })],
            })),
        })
        .collect();
    object.insert("messages".to_string(), JsonValue::Array(messages));

    if !request.tools.is_empty() {
        let tools = request
            .tools
            .iter()
            .map(|tool| {
                crate::json!({
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": tool.input_schema,
                })
            })
            .collect();
        object.insert("tools".to_string(), JsonValue::Array(tools));
    }
    if let Some(temperature) = request.temperature {
        object.insert(
            "temperature".to_string(),
            JsonValue::Number(temperature as f64),
        );
    }
    JsonValue::Object(object).to_string_compact()
}

fn build_openai_prompt_payload(
    model: &str,
    prompt: &str,
    temperature: Option<f32>,
    seed: Option<u64>,
    max_output_tokens: Option<usize>,
    stream: bool,
) -> String {
    let JsonValue::Object(mut object) = crate::json!({
        "model": model,
        "messages": vec![crate::json!({ "role": "user", "content": prompt })],
    }) else {
        unreachable!()
    };
    if let Some(temperature) = temperature {
        object.insert(
            "temperature".to_string(),
            JsonValue::Number(temperature as f64),
        );
    }
    if let Some(seed) = seed {
        object.insert("seed".to_string(), JsonValue::Number(seed as f64));
    }
    if let Some(max_output_tokens) = max_output_tokens {
        object.insert(
            "max_tokens".to_string(),
            JsonValue::Number(max_output_tokens as f64),
        );
    }
    if stream {
        object.insert("stream".to_string(), JsonValue::Bool(true));
        object.insert(
            "stream_options".to_string(),
            crate::json!({ "include_usage": true }),
        );
    }
    JsonValue::Object(object).to_string_compact()
}

fn build_anthropic_prompt_payload(
    model: &str,
    prompt: &str,
    temperature: Option<f32>,
    max_output_tokens: Option<usize>,
) -> String {
    let JsonValue::Object(mut object) = crate::json!({
        "model": model,
        "max_tokens": max_output_tokens.unwrap_or(512),
        "messages": vec![crate::json!({ "role": "user", "content": prompt })],
    }) else {
        unreachable!()
    };
    if let Some(temperature) = temperature {
        object.insert(
            "temperature".to_string(),
            JsonValue::Number(temperature as f64),
        );
    }
    JsonValue::Object(object).to_string_compact()
}

fn extract_text_from_parts(parts: &[JsonValue]) -> Option<String> {
    let mut chunks = Vec::new();
    for part in parts {
        if let Some(text) = part.as_str() {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                chunks.push(trimmed.to_string());
            }
            continue;
        }

        let Some(object) = part.as_object() else {
            continue;
        };
        let Some(text) = object.get("text").and_then(JsonValue::as_str) else {
            continue;
        };
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            chunks.push(trimmed.to_string());
        }
    }

    if chunks.is_empty() {
        None
    } else {
        Some(chunks.join("\n\n"))
    }
}

fn parse_openai_prompt_response(
    body: &str,
    requested_model: &str,
) -> RedDBResult<AiPromptResponse> {
    let parsed = parse_json(body)
        .map_err(|err| RedDBError::Query(format!("invalid OpenAI prompt JSON response: {err}")))?;
    let json = JsonValue::from(parsed);

    let model = json
        .get("model")
        .and_then(JsonValue::as_str)
        .unwrap_or(requested_model)
        .to_string();

    let Some(choices) = json.get("choices").and_then(JsonValue::as_array) else {
        return Err(query_error!(
            "OpenAI prompt response missing 'choices' array"
        ));
    };
    let Some(first_choice) = choices.first() else {
        return Err(query_error!("OpenAI prompt response contains no choices"));
    };

    let output_text = first_choice
        .get("message")
        .and_then(|message| {
            if let Some(text) = message.get("content").and_then(JsonValue::as_str) {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
            message
                .get("content")
                .and_then(JsonValue::as_array)
                .and_then(extract_text_from_parts)
        })
        .ok_or_else(|| {
            RedDBError::Query("OpenAI prompt response missing text content".to_string())
        })?;

    let prompt_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("prompt_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let completion_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("completion_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let total_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("total_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok())
        .or_else(|| match (prompt_tokens, completion_tokens) {
            (Some(prompt), Some(completion)) => Some(prompt.saturating_add(completion)),
            _ => None,
        });

    let stop_reason = first_choice
        .get("finish_reason")
        .and_then(JsonValue::as_str)
        .map(str::to_string);

    Ok(AiPromptResponse {
        provider: "openai",
        model,
        output_text,
        output_chunks: None,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason,
    })
}

fn parse_openai_streaming_prompt_response(
    body: &str,
    requested_model: &str,
) -> RedDBResult<AiPromptResponse> {
    let mut model = requested_model.to_string();
    let mut chunks = Vec::new();
    let mut prompt_tokens = None;
    let mut completion_tokens = None;
    let mut total_tokens = None;
    let mut stop_reason = None;

    for line in body.lines() {
        let line = line.trim();
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        if data == "[DONE]" {
            break;
        }

        let parsed = parse_json(data).map_err(|err| {
            RedDBError::Query(format!(
                "invalid OpenAI streaming prompt JSON response: {err}"
            ))
        })?;
        let json = JsonValue::from(parsed);
        if let Some(value) = json.get("model").and_then(JsonValue::as_str) {
            model = value.to_string();
        }
        if let Some(usage) = json.get("usage") {
            prompt_tokens = usage
                .get("prompt_tokens")
                .and_then(JsonValue::as_i64)
                .and_then(|value| u64::try_from(value).ok())
                .or(prompt_tokens);
            completion_tokens = usage
                .get("completion_tokens")
                .and_then(JsonValue::as_i64)
                .and_then(|value| u64::try_from(value).ok())
                .or(completion_tokens);
            total_tokens = usage
                .get("total_tokens")
                .and_then(JsonValue::as_i64)
                .and_then(|value| u64::try_from(value).ok())
                .or(total_tokens);
        }

        let Some(choices) = json.get("choices").and_then(JsonValue::as_array) else {
            continue;
        };
        let Some(first_choice) = choices.first() else {
            continue;
        };
        if let Some(reason) = first_choice
            .get("finish_reason")
            .and_then(JsonValue::as_str)
        {
            stop_reason = Some(reason.to_string());
        }
        if let Some(text) = first_choice
            .get("delta")
            .and_then(|delta| delta.get("content"))
            .and_then(JsonValue::as_str)
        {
            if !text.is_empty() {
                chunks.push(text.to_string());
            }
        }
    }

    reject_query_if!(
        chunks.is_empty(),
        "OpenAI streaming prompt response missing text content"
    );

    let output_text = chunks.concat();
    let total_tokens = total_tokens.or_else(|| match (prompt_tokens, completion_tokens) {
        (Some(prompt), Some(completion)) => Some(prompt.saturating_add(completion)),
        _ => None,
    });

    Ok(AiPromptResponse {
        provider: "openai",
        model,
        output_text,
        output_chunks: Some(chunks),
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason,
    })
}

fn parse_anthropic_prompt_response(
    body: &str,
    requested_model: &str,
) -> RedDBResult<AiPromptResponse> {
    let parsed = parse_json(body).map_err(|err| {
        RedDBError::Query(format!("invalid Anthropic prompt JSON response: {err}"))
    })?;
    let json = JsonValue::from(parsed);

    let model = json
        .get("model")
        .and_then(JsonValue::as_str)
        .unwrap_or(requested_model)
        .to_string();

    let Some(content_parts) = json.get("content").and_then(JsonValue::as_array) else {
        return Err(query_error!(
            "Anthropic prompt response missing 'content' array"
        ));
    };

    let output_text = extract_text_from_parts(content_parts).ok_or_else(|| {
        RedDBError::Query("Anthropic prompt response missing text content".to_string())
    })?;

    let prompt_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("input_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let completion_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("output_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let total_tokens = match (prompt_tokens, completion_tokens) {
        (Some(prompt), Some(completion)) => Some(prompt.saturating_add(completion)),
        _ => None,
    };

    let stop_reason = json
        .get("stop_reason")
        .and_then(JsonValue::as_str)
        .map(str::to_string);

    Ok(AiPromptResponse {
        provider: "anthropic",
        model,
        output_text,
        output_chunks: None,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason,
    })
}

fn parse_tool_arguments(value: &JsonValue, provider: &str) -> RedDBResult<JsonValue> {
    if let Some(raw) = value.as_str() {
        let parsed = parse_json(raw).map_err(|err| {
            RedDBError::Query(format!(
                "invalid {provider} tool arguments JSON response: {err}"
            ))
        })?;
        return Ok(JsonValue::from(parsed));
    }
    if value.as_object().is_some() {
        return Ok(value.clone());
    }
    Err(query_error!(
        "{provider} tool arguments must be a JSON object"
    ))
}

fn parse_openai_chat_response(body: &str, requested_model: &str) -> RedDBResult<AiChatResponse> {
    let parsed = parse_json(body)
        .map_err(|err| RedDBError::Query(format!("invalid OpenAI chat JSON response: {err}")))?;
    let json = JsonValue::from(parsed);
    let model = json
        .get("model")
        .and_then(JsonValue::as_str)
        .unwrap_or(requested_model)
        .to_string();
    let first_choice = json
        .get("choices")
        .and_then(JsonValue::as_array)
        .and_then(|choices| choices.first())
        .ok_or_else(|| RedDBError::Query("OpenAI chat response contains no choices".to_string()))?;
    let message = first_choice.get("message").ok_or_else(|| {
        RedDBError::Query("OpenAI chat response missing assistant message".to_string())
    })?;
    let output_text = message.get("content").and_then(|content| {
        content
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or_else(|| content.as_array().and_then(extract_text_from_parts))
    });
    let mut tool_calls = Vec::new();
    for item in message
        .get("tool_calls")
        .and_then(JsonValue::as_array)
        .unwrap_or(&[])
    {
        let id = item
            .get("id")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| RedDBError::Query("OpenAI tool call is missing `id`".to_string()))?;
        let function = item.get("function").ok_or_else(|| {
            RedDBError::Query("OpenAI tool call is missing `function`".to_string())
        })?;
        let name = function
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| RedDBError::Query("OpenAI tool call is missing `name`".to_string()))?;
        let arguments = function.get("arguments").ok_or_else(|| {
            RedDBError::Query("OpenAI tool call is missing `arguments`".to_string())
        })?;
        tool_calls.push(AiToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments: parse_tool_arguments(arguments, "OpenAI")?,
        });
    }
    reject_query_if!(
        output_text.is_none() && tool_calls.is_empty(),
        "OpenAI chat response contains neither text nor tool calls"
    );

    let prompt_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("prompt_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let completion_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("completion_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let total_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("total_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok())
        .or_else(|| match (prompt_tokens, completion_tokens) {
            (Some(prompt), Some(completion)) => Some(prompt.saturating_add(completion)),
            _ => None,
        });
    Ok(AiChatResponse {
        provider: "openai",
        model,
        output_text,
        tool_calls,
        prompt_tokens,
        completion_tokens,
        total_tokens,
        stop_reason: first_choice
            .get("finish_reason")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn parse_anthropic_chat_response(body: &str, requested_model: &str) -> RedDBResult<AiChatResponse> {
    let parsed = parse_json(body)
        .map_err(|err| RedDBError::Query(format!("invalid Anthropic chat JSON response: {err}")))?;
    let json = JsonValue::from(parsed);
    let content = json
        .get("content")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| {
            RedDBError::Query("Anthropic chat response missing 'content' array".to_string())
        })?;
    let output_text = extract_text_from_parts(content);
    let mut tool_calls = Vec::new();
    for block in content {
        if block.get("type").and_then(JsonValue::as_str) != Some("tool_use") {
            continue;
        }
        let id = block
            .get("id")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| RedDBError::Query("Anthropic tool call is missing `id`".to_string()))?;
        let name = block
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| {
                RedDBError::Query("Anthropic tool call is missing `name`".to_string())
            })?;
        let arguments = block.get("input").ok_or_else(|| {
            RedDBError::Query("Anthropic tool call is missing `input`".to_string())
        })?;
        tool_calls.push(AiToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments: parse_tool_arguments(arguments, "Anthropic")?,
        });
    }
    reject_query_if!(
        output_text.is_none() && tool_calls.is_empty(),
        "Anthropic chat response contains neither text nor tool calls"
    );
    let prompt_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("input_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let completion_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("output_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    Ok(AiChatResponse {
        provider: "anthropic",
        model: json
            .get("model")
            .and_then(JsonValue::as_str)
            .unwrap_or(requested_model)
            .to_string(),
        output_text,
        tool_calls,
        prompt_tokens,
        completion_tokens,
        total_tokens: match (prompt_tokens, completion_tokens) {
            (Some(prompt), Some(completion)) => Some(prompt.saturating_add(completion)),
            _ => None,
        },
        stop_reason: json
            .get("stop_reason")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn parse_openai_embedding_response(body: &str) -> RedDBResult<OpenAiEmbeddingResponse> {
    let parsed = parse_json(body).map_err(|err| {
        RedDBError::Query(format!("invalid OpenAI embeddings JSON response: {err}"))
    })?;
    let json = JsonValue::from(parsed);

    let model = json
        .get("model")
        .and_then(JsonValue::as_str)
        .unwrap_or(DEFAULT_OPENAI_EMBEDDING_MODEL)
        .to_string();

    let Some(data) = json.get("data").and_then(JsonValue::as_array) else {
        return Err(query_error!("OpenAI response missing 'data' array"));
    };

    let mut rows: Vec<(usize, Vec<f32>)> = Vec::with_capacity(data.len());
    for (position, item) in data.iter().enumerate() {
        let index = item
            .get("index")
            .and_then(JsonValue::as_i64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(position);

        let Some(embedding_values) = item.get("embedding").and_then(JsonValue::as_array) else {
            return Err(query_error!(
                "OpenAI response contains item without 'embedding' array"
            ));
        };
        reject_query_if!(
            embedding_values.is_empty(),
            "OpenAI response contains empty embedding vector"
        );

        let mut embedding = Vec::with_capacity(embedding_values.len());
        for value in embedding_values {
            let Some(number) = value.as_f64() else {
                return Err(query_error!(
                    "OpenAI response contains non-numeric embedding value"
                ));
            };
            embedding.push(number as f32);
        }
        rows.push((index, embedding));
    }
    rows.sort_by_key(|(index, _)| *index);
    let embeddings = rows.into_iter().map(|(_, embedding)| embedding).collect();

    let prompt_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("prompt_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());
    let total_tokens = json
        .get("usage")
        .and_then(|usage| usage.get("total_tokens"))
        .and_then(JsonValue::as_i64)
        .and_then(|value| u64::try_from(value).ok());

    Ok(OpenAiEmbeddingResponse {
        provider: "openai",
        model,
        embeddings,
        prompt_tokens,
        total_tokens,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    fn parse_payload(payload: &str) -> JsonValue {
        JsonValue::from(parse_json(payload).expect("valid JSON"))
    }

    fn kv_map<'a>(
        entries: &'a [(&'a str, &'a str)],
    ) -> impl Fn(&str) -> crate::RedDBResult<Option<String>> + 'a {
        move |key| {
            Ok(entries
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_string()))
        }
    }

    fn empty_kv(_: &str) -> crate::RedDBResult<Option<String>> {
        Ok(None)
    }

    fn with_env(name: &str, value: &str, f: impl FnOnce()) {
        std::env::set_var(name, value);
        f();
        std::env::remove_var(name);
    }

    fn compat_chat_req(
        api_base: &str,
        api_key: &str,
        model: &str,
        prompt: &str,
    ) -> OpenAiCompatChatRequest {
        OpenAiCompatChatRequest {
            api_base: api_base.to_string(),
            api_key: api_key.to_string(),
            model: model.to_string(),
            prompt: prompt.to_string(),
            temperature: None,
            seed: None,
            max_output_tokens: None,
            extra_headers: vec![],
        }
    }

    fn chat_fixture() -> AiChatRequest {
        AiChatRequest {
            messages: vec![
                AiChatMessage::System("system policy".to_string()),
                AiChatMessage::User("find passport 123".to_string()),
                AiChatMessage::Assistant {
                    content: None,
                    tool_calls: vec![AiToolCall {
                        id: "call_1".to_string(),
                        name: "reddb_find_field".to_string(),
                        arguments: crate::json!({ "field": "passport_number" }),
                    }],
                },
                AiChatMessage::ToolResult {
                    call_id: "call_1".to_string(),
                    name: "reddb_find_field".to_string(),
                    content: "authorized result".to_string(),
                },
            ],
            tools: vec![AiToolDefinition {
                name: "reddb_find_field".to_string(),
                description: "Find a visible field".to_string(),
                input_schema: crate::json!({ "type": "object" }),
            }],
            temperature: Some(0.0),
            seed: Some(7),
            max_output_tokens: Some(256),
        }
    }

    #[test]
    fn openai_chat_uses_native_tool_wire_contract() {
        let json = parse_payload(&build_openai_chat_payload("gpt-test", &chat_fixture()));
        let messages = json["messages"].as_array().expect("messages");
        assert_eq!(
            messages[2]["tool_calls"].as_array().unwrap()[0]["function"]["name"].as_str(),
            Some("reddb_find_field")
        );
        assert_eq!(messages[3]["tool_call_id"].as_str(), Some("call_1"));
        assert!(json["tools"].as_array().is_some());
    }

    #[test]
    fn anthropic_chat_uses_native_tool_wire_contract() {
        let json = parse_payload(&build_anthropic_chat_payload(
            "claude-test",
            &chat_fixture(),
        ));
        assert_eq!(json["system"].as_str(), Some("system policy"));
        let messages = json["messages"].as_array().expect("messages");
        assert_eq!(
            messages[1]["content"].as_array().unwrap()[0]["type"].as_str(),
            Some("tool_use")
        );
        assert_eq!(
            messages[2]["content"].as_array().unwrap()[0]["tool_use_id"].as_str(),
            Some("call_1")
        );
    }

    #[test]
    fn native_provider_responses_preserve_structured_tool_calls() {
        let openai = parse_openai_chat_response(
            r#"{"model":"gpt-test","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_9","type":"function","function":{"name":"reddb_final_query","arguments":"{\"sql\":\"SELECT 1\",\"params\":[],\"purpose\":\"answer\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":4}}"#,
            "fallback",
        )
        .expect("OpenAI response");
        assert_eq!(
            (openai.tool_calls[0].name.as_str(), openai.total_tokens),
            ("reddb_final_query", Some(14))
        );

        let anthropic = parse_anthropic_chat_response(
            r#"{"model":"claude-test","content":[{"type":"tool_use","id":"tool_2","name":"reddb_query","input":{"sql":"SELECT 1","params":[],"purpose":"inspect"}}],"stop_reason":"tool_use","usage":{"input_tokens":8,"output_tokens":3}}"#,
            "fallback",
        )
        .expect("Anthropic response");
        assert_eq!(
            (anthropic.tool_calls[0].id.as_str(), anthropic.total_tokens),
            ("tool_2", Some(11))
        );
    }

    #[test]
    fn parse_openai_embedding_response_extracts_vectors() {
        let body = r#"{"object":"list","data":[{"object":"embedding","index":1,"embedding":[0.3,0.4]},{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":12,"total_tokens":12}}"#;
        let result = parse_openai_embedding_response(body).expect("response should parse");
        assert_eq!(result.provider, "openai");
        assert_eq!(result.model, "text-embedding-3-small");
        assert_eq!(result.embeddings, vec![vec![0.1, 0.2], vec![0.3, 0.4]]);
        assert_eq!(
            (result.prompt_tokens, result.total_tokens),
            (Some(12), Some(12))
        );
    }

    #[test]
    fn openai_error_message_extracts_nested_message() {
        let body = r#"{"error":{"message":"bad api key","type":"invalid_request_error"}}"#;
        assert_eq!(openai_error_message(body).as_deref(), Some("bad api key"));
    }

    #[test]
    fn parse_openai_prompt_response_extracts_text_and_usage() {
        let body = r#"{"id":"chatcmpl_1","object":"chat.completion","model":"gpt-4.1-mini","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"Resumo pronto."}}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}"#;
        let p = parse_openai_prompt_response(body, DEFAULT_OPENAI_PROMPT_MODEL).expect("parse");
        assert_eq!(
            (p.provider, p.model.as_str(), p.output_text.as_str()),
            ("openai", "gpt-4.1-mini", "Resumo pronto.")
        );
        assert_eq!(
            (p.prompt_tokens, p.completion_tokens, p.total_tokens),
            (Some(10), Some(4), Some(14))
        );
        assert_eq!(p.stop_reason.as_deref(), Some("stop"));
    }

    #[test]
    fn parse_anthropic_prompt_response_extracts_text_and_usage() {
        let body = r#"{"id":"msg_1","model":"claude-3-5-haiku-latest","type":"message","content":[{"type":"text","text":"Action complete."}],"usage":{"input_tokens":11,"output_tokens":5},"stop_reason":"end_turn"}"#;
        let p =
            parse_anthropic_prompt_response(body, DEFAULT_ANTHROPIC_PROMPT_MODEL).expect("parse");
        assert_eq!(
            (p.provider, p.model.as_str(), p.output_text.as_str()),
            ("anthropic", "claude-3-5-haiku-latest", "Action complete.")
        );
        assert_eq!(
            (p.prompt_tokens, p.completion_tokens, p.total_tokens),
            (Some(11), Some(5), Some(16))
        );
        assert_eq!(p.stop_reason.as_deref(), Some("end_turn"));
    }

    #[test]
    fn resolve_api_key_prefers_new_vault_path_over_removed_paths() {
        let (provider, alias) = (AiProvider::OpenAi, "vault_unit_alias");
        let secret = ai_api_secret_path(&provider, alias);
        let legacy = removed_plaintext_config_key(&provider, alias);
        let old_vault = removed_vault_api_key_path(&provider, alias);
        let resolved = resolve_api_key(
            &provider,
            Some(alias),
            kv_map(&[
                (&secret, "vault-key"),
                (&legacy, "stale-key"),
                (&old_vault, "stale-key"),
            ]),
        )
        .expect("resolve");
        assert_eq!(resolved, "vault-key");
    }

    #[test]
    fn resolve_api_key_rejects_removed_plaintext_config_path() {
        let provider = AiProvider::Custom("cred1745legacy".to_string());
        let removed = removed_plaintext_config_key(&provider, "prod");
        let new_path = ai_api_secret_path(&provider, "prod");
        let msg = resolve_api_key(
            &provider,
            Some("prod"),
            kv_map(&[(&removed, "stale-plaintext-key")]),
        )
        .expect_err("must reject removed path")
        .to_string();
        assert!(msg.contains(&removed) && msg.contains(&new_path), "{msg}");
    }

    #[test]
    fn resolve_api_key_rejects_removed_vault_api_key_path() {
        let provider = AiProvider::Custom("cred1745oldvault".to_string());
        let removed = removed_vault_api_key_path(&provider, "default");
        let new_path = ai_api_secret_path(&provider, "default");
        let msg = resolve_api_key(&provider, None, kv_map(&[(&removed, "stale-vault-key")]))
            .expect_err("must reject removed vault path")
            .to_string();
        assert!(msg.contains(&removed) && msg.contains(&new_path), "{msg}");
    }

    #[test]
    fn resolve_api_key_alias_token_overrides_default_per_request() {
        let provider = AiProvider::OpenAi;
        let def_p = ai_api_secret_path(&provider, "default");
        let prod_p = ai_api_secret_path(&provider, "prod");
        let entries = [
            (def_p.as_str(), "default-token"),
            (prod_p.as_str(), "prod-token"),
        ];
        assert_eq!(
            resolve_api_key(&provider, Some("prod"), kv_map(&entries)).expect("prod"),
            "prod-token"
        );
        assert_eq!(
            resolve_api_key(&provider, None, kv_map(&entries)).expect("default"),
            "default-token"
        );
    }

    #[test]
    fn ai_api_secret_path_uses_providers_tokens_shape() {
        assert_eq!(
            ai_api_secret_path(&AiProvider::OpenAi, "default"),
            "red.secret.ai.providers.openai.tokens.default"
        );
        assert_eq!(
            ai_api_secret_path(&AiProvider::OpenAi, "Prod"),
            "red.secret.ai.providers.openai.tokens.prod"
        );
    }

    #[test]
    fn resolve_api_key_uses_default_vault_secret_path() {
        let provider = AiProvider::OpenAi;
        let path = ai_api_secret_path(&provider, "default");
        assert_eq!(
            resolve_api_key(&provider, None, kv_map(&[(&path, "default-vault-key")])).unwrap(),
            "default-vault-key"
        );
    }

    #[test]
    fn resolve_api_key_uses_env_when_no_vault_entry() {
        let provider = AiProvider::Custom("cred1270envonly".to_string());
        with_env(&provider.default_key_env_name(), "env-fallback-key", || {
            assert_eq!(
                resolve_api_key(&provider, None, empty_kv).unwrap(),
                "env-fallback-key"
            );
        });
    }

    #[test]
    fn resolve_api_key_prefers_vault_over_env() {
        let provider = AiProvider::Custom("cred1270both".to_string());
        let secret = ai_api_secret_path(&provider, "default");
        with_env(&provider.default_key_env_name(), "env-fallback-key", || {
            assert_eq!(
                resolve_api_key(&provider, None, kv_map(&[(&secret, "vault-managed-key")]))
                    .unwrap(),
                "vault-managed-key"
            );
        });
    }

    #[test]
    fn resolve_api_key_alias_prefers_vault_over_env() {
        let provider = AiProvider::Custom("cred1270alias".to_string());
        let secret = ai_api_secret_path(&provider, "prod");
        with_env(
            &provider.alias_key_env_name("prod"),
            "env-alias-key",
            || {
                assert_eq!(
                    resolve_api_key(
                        &provider,
                        Some("prod"),
                        kv_map(&[(&secret, "vault-alias-key")])
                    )
                    .unwrap(),
                    "vault-alias-key"
                );
            },
        );
    }

    #[test]
    fn resolve_api_key_alias_falls_back_to_env_without_vault() {
        let provider = AiProvider::Custom("cred1270aliasenv".to_string());
        with_env(
            &provider.alias_key_env_name("prod"),
            "env-alias-key",
            || {
                assert_eq!(
                    resolve_api_key(&provider, Some("prod"), empty_kv).unwrap(),
                    "env-alias-key"
                );
            },
        );
    }

    #[test]
    fn openai_prompt_payload_includes_temperature_and_seed_when_present() {
        let parsed = parse_payload(&build_openai_prompt_payload(
            "gpt-4.1-mini",
            "hello",
            Some(0.0),
            Some(42),
            Some(128),
            false,
        ));
        assert_eq!(parsed["temperature"].as_f64(), Some(0.0));
        assert_eq!(parsed["seed"].as_u64(), Some(42));
        assert_eq!(parsed["max_tokens"].as_u64(), Some(128));
    }

    #[test]
    fn openai_prompt_payload_omits_seed_when_none() {
        let parsed = parse_payload(&build_openai_prompt_payload(
            "gpt-4.1-mini",
            "hello",
            Some(0.0),
            None,
            None,
            false,
        ));
        assert!(parsed.get("seed").is_none() && parsed.get("stream").is_none());
        assert_eq!(parsed["temperature"].as_f64(), Some(0.0));
    }

    #[test]
    fn openai_prompt_payload_default_seed_is_portable_and_matches_audit() {
        use crate::runtime::ai::{determinism_decider, provider_capabilities::Registry};
        let applied = determinism_decider::decide(
            determinism_decider::Inputs {
                question: "what is the meaning of life?",
                sources_fingerprint: "abc123",
            },
            Registry::default().capabilities("openrouter"),
            determinism_decider::Overrides::default(),
            determinism_decider::Settings::default(),
        );
        let parsed = parse_payload(&build_openai_prompt_payload(
            "google/gemini-2.5-flash-lite",
            "hello",
            applied.temperature,
            applied.seed,
            None,
            false,
        ));
        let seed = parsed["seed"].as_u64().expect("default seed");
        assert!(seed <= i32::MAX as u64);
        assert_eq!(Some(seed), applied.seed);
    }

    #[test]
    fn openai_prompt_payload_enables_stream_options() {
        let parsed = parse_payload(&build_openai_prompt_payload(
            "gpt-4.1-mini",
            "hello",
            Some(0.0),
            None,
            None,
            true,
        ));
        assert_eq!(parsed["stream"].as_bool(), Some(true));
        assert_eq!(
            parsed["stream_options"]["include_usage"].as_bool(),
            Some(true)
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
        assert_eq!(
            (parsed.model.as_str(), parsed.output_text.as_str()),
            ("gpt-test", "login failed")
        );
        assert_eq!(
            parsed.output_chunks.as_deref(),
            Some(["login ".to_string(), "failed".to_string()].as_slice())
        );
        assert_eq!(
            (
                parsed.prompt_tokens,
                parsed.completion_tokens,
                parsed.total_tokens
            ),
            (Some(12), Some(2), Some(14))
        );
        assert_eq!(parsed.stop_reason.as_deref(), Some("stop"));
    }

    fn openai_prompt_req(model: &str, prompt: &str) -> OpenAiPromptRequest {
        OpenAiPromptRequest {
            api_key: "key".to_string(),
            model: model.to_string(),
            prompt: prompt.to_string(),
            temperature: None,
            seed: None,
            max_output_tokens: None,
            api_base: "https://api.openai.com/v1".to_string(),
            stream: false,
        }
    }

    #[tokio::test]
    async fn openai_prompt_async_rejects_empty_model() {
        let transport = crate::runtime::ai::transport::AiTransport::new(Default::default());
        let err = openai_prompt_async(&transport, openai_prompt_req("  ", "hello"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("model cannot be empty"));
    }

    #[tokio::test]
    async fn openai_prompt_async_rejects_empty_prompt() {
        let transport = crate::runtime::ai::transport::AiTransport::new(Default::default());
        let err = openai_prompt_async(&transport, openai_prompt_req("gpt-4.1-mini", ""))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("prompt cannot be empty"));
    }

    // ========================================================================
    // openai-compat client tests (issue gh-516)
    // ========================================================================

    struct CapturedRequest {
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: String,
    }

    fn parse_http_request(stream: &mut std::net::TcpStream) -> CapturedRequest {
        let (mut buf, mut data) = ([0u8; 8192], Vec::new());
        loop {
            let read = stream.read(&mut buf).unwrap_or(0);
            if read == 0 {
                break;
            }
            data.extend_from_slice(&buf[..read]);
            if let Some(idx) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                let header_len = idx + 4;
                let header_str = String::from_utf8_lossy(&data[..idx]).to_string();
                let mut lines = header_str.split("\r\n");
                let mut parts = lines.next().unwrap_or("").split_whitespace();
                let method = parts.next().unwrap_or("").to_string();
                let path = parts.next().unwrap_or("").to_string();
                let (mut headers, mut content_length) = (Vec::new(), 0usize);
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        let (k, v) = (k.trim().to_string(), v.trim().to_string());
                        if k.eq_ignore_ascii_case("content-length") {
                            content_length = v.parse().unwrap_or(0);
                        }
                        headers.push((k, v));
                    }
                }
                while data.len() < header_len + content_length {
                    let read = stream.read(&mut buf).unwrap_or(0);
                    if read == 0 {
                        break;
                    }
                    data.extend_from_slice(&buf[..read]);
                }
                let body = String::from_utf8_lossy(&data[header_len..header_len + content_length])
                    .to_string();
                return CapturedRequest {
                    method,
                    path,
                    headers,
                    body,
                };
            }
        }
        CapturedRequest {
            method: String::new(),
            path: String::new(),
            headers: Vec::new(),
            body: String::new(),
        }
    }

    fn spawn_mock(
        status: u16,
        response_body: &'static str,
    ) -> (String, Arc<Mutex<Option<CapturedRequest>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let captured = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured);
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                *captured_clone.lock().unwrap() = Some(parse_http_request(&mut stream));
                let status_line = match status {
                    400 => "400 Bad Request",
                    401 => "401 Unauthorized",
                    500 => "500 Internal Server Error",
                    _ => "200 OK",
                };
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                    response_body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        (format!("http://{addr}"), captured)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gateway_registration_drives_http_grpc_and_batch_with_saved_connection() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::auth::{AuthConfig, AuthStore};
        use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
        let path = std::env::temp_dir().join(format!(
            "reddb_gateway_roundtrip_{}_{}.rdb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos(),
        ));
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(StorageDeployPreset::Serverless.selection())
                .expect("profile"),
        )
        .expect("runtime");
        let db = runtime.db();
        let store = db.store();
        let pager = store.pager().expect("pager");
        let auth = Arc::new(
            AuthStore::with_vault_certificate(
                AuthConfig::default(),
                Arc::clone(pager),
                "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            )
            .expect("vault"),
        );
        let server = crate::server::RedDBServer::new(runtime.clone()).with_auth(auth);
        let embedding_body =
            r#"{"data":[{"index":0,"embedding":[0.1,0.2]}],"model":"Gateway/Embedding"}"#;
        for operation in [
            "prompt",
            "ask",
            "http-embeddings",
            "grpc-embeddings",
            "batch",
            "auto-embed",
        ] {
            let response_body = match operation {
                "prompt" => {
                    r#"{"choices":[{"message":{"content":"hello"}}],"model":"Gateway/Chat"}"#
                }
                "ask" => {
                    r#"{"choices":[{"message":{"content":"{\"intent\":\"synthesis\",\"query\":null,\"rationale\":\"summarize the matching rows\"}"}}],"model":"Gateway/Chat"}"#
                }
                _ => embedding_body,
            };
            let (base, captured) = spawn_mock(200, response_body);
            let endpoint = format!("{base}/Gateway/v1");
            let registration = format!(
                r#"{{"provider":"red-router","alias":"mine","api_key":"synthetic-gateway-key","endpoint":"{endpoint}","default":true,"model":"Gateway/Chat"}}"#
            );
            let resp = server.handle_ai_credentials(registration.into_bytes());
            assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
            assert!(!String::from_utf8_lossy(&resp.body).contains("synthetic-gateway-key"));
            assert_eq!(
                runtime
                    .db()
                    .store()
                    .get_config("ai.providers.red-router.base_url"),
                Some(reddb_types::Value::text(endpoint.clone()))
            );
            assert_eq!(
                runtime
                    .red_config_entry("ai.providers.red-router.base_url")
                    .unwrap()
                    .map(|(v, _)| v),
                Some(reddb_types::Value::text(endpoint.clone()))
            );
            assert_eq!(
                runtime
                    .red_config_entry("ai.inference.provider")
                    .unwrap()
                    .map(|(v, _)| v),
                Some(reddb_types::Value::text("red-router"))
            );
            match operation {
                "prompt" => {
                    let r = server.handle_ai_prompt(br#"{"prompt":"hi"}"#.to_vec());
                    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
                }
                "ask" => {
                    let r = server.handle_ai_ask(
                        br#"{"question":"summarize yesterday","credential":"mine"}"#.to_vec(),
                    );
                    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
                }
                "auto-embed" => {
                    runtime.execute_query("INSERT INTO gateway_batch (body) VALUES ('hi') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Gateway/Embedding'").expect("auto embed");
                    assert_eq!(
                        runtime
                            .execute_query("SELECT * FROM gateway_batch")
                            .unwrap()
                            .result
                            .records
                            .len(),
                        2
                    );
                }
                "http-embeddings" => {
                    let r = server.handle_ai_embeddings(
                        br#"{"model":"Gateway/Embedding","input":"hi"}"#.to_vec(),
                    );
                    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
                }
                "grpc-embeddings" => {
                    let payload =
                        crate::serde_json::json!({"model":"Gateway/Embedding","input":"hi"});
                    grpc_embeddings(&runtime, &payload).expect("gRPC embedding");
                }
                "batch" => {
                    let conn =
                        resolve_connection_from_runtime(&AiProvider::RedRouter, None, &runtime)
                            .expect("connection");
                    let client =
                        crate::runtime::ai::batch_client::AiBatchClient::from_runtime(&runtime);
                    let vectors = client
                        .embed_batch_at(
                            &AiProvider::RedRouter,
                            "Gateway/Embedding",
                            &conn.api_key,
                            &conn.api_base,
                            vec!["hi".to_string()],
                        )
                        .await
                        .expect("batch");
                    assert_eq!(vectors, vec![vec![0.1, 0.2]]);
                }
                _ => unreachable!("listed operation"),
            }
            let req = captured.lock().unwrap().take().expect("request");
            let (suffix, model) = if matches!(operation, "prompt" | "ask") {
                ("chat/completions", "Gateway/Chat")
            } else {
                ("embeddings", "Gateway/Embedding")
            };
            assert_eq!(req.path, format!("/Gateway/v1/{suffix}"));
            assert!(req
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("authorization")
                    && v == "Bearer synthetic-gateway-key"));
            assert!(req.body.contains(model), "{}", req.body);
        }
        drop(server);
        drop(runtime);
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn openai_compat_chat_roundtrip_honors_arbitrary_api_base_and_headers() {
        let body = r#"{"id":"chatcmpl_x","model":"custom-model","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}}"#;
        let (base, captured) = spawn_mock(200, body);
        let mut req = compat_chat_req(&base, "sk-test", "custom-model", "say hi");
        req.extra_headers
            .push(("X-Custom-Tag".to_string(), "abc".to_string()));
        let resp = openai_compat_chat(req).expect("ok");
        assert_eq!(
            (
                resp.output_text.as_str(),
                resp.model.as_str(),
                resp.stop_reason.as_deref()
            ),
            ("hi", "custom-model", Some("stop"))
        );
        assert_eq!(
            (
                resp.usage.input_tokens,
                resp.usage.output_tokens,
                resp.usage.total_tokens
            ),
            (Some(7), Some(2), Some(9))
        );

        let cap = captured.lock().unwrap().take().expect("captured");
        assert_eq!(
            (cap.method.as_str(), cap.path.as_str()),
            ("POST", "/chat/completions")
        );
        assert!(cap
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("authorization") && v == "Bearer sk-test"));
        assert!(cap
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("x-custom-tag") && v == "abc"));
        assert!(cap.body.contains("\"model\":\"custom-model\""));
    }

    #[test]
    fn openai_compat_embeddings_roundtrip_with_dimensions() {
        let body = r#"{"object":"list","model":"embed-model","data":[{"object":"embedding","index":0,"embedding":[0.5,0.25]}],"usage":{"prompt_tokens":4,"total_tokens":4}}"#;
        let (base, captured) = spawn_mock(200, body);
        let resp = openai_compat_embeddings(OpenAiCompatEmbeddingsRequest {
            api_base: base,
            api_key: "sk-emb".to_string(),
            model: "embed-model".to_string(),
            inputs: vec!["hello".to_string()],
            dimensions: Some(2),
            extra_headers: vec![],
        })
        .expect("ok");
        assert_eq!(resp.embeddings, vec![vec![0.5_f32, 0.25_f32]]);
        assert_eq!(
            (resp.usage.input_tokens, resp.usage.total_tokens),
            (Some(4), Some(4))
        );
        let cap = captured.lock().unwrap().take().expect("captured");
        assert_eq!(cap.path, "/embeddings");
        assert!(cap.body.contains("\"dimensions\":2"));
    }

    #[test]
    fn openai_compat_chat_non_2xx_returns_structured_error() {
        let (base, _captured) = spawn_mock(
            401,
            r#"{"error":{"message":"bad api key","type":"invalid_request_error"}}"#,
        );
        let err = openai_compat_chat(compat_chat_req(&base, "bad", "m", "hi"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("status 401") && err.contains("bad api key"),
            "got: {err}"
        );
    }

    #[test]
    fn openai_compat_chat_rejects_empty_model_and_prompt() {
        assert!(
            openai_compat_chat(compat_chat_req("http://localhost:1", "k", "  ", "hi"))
                .unwrap_err()
                .to_string()
                .contains("model cannot be empty")
        );
        assert!(
            openai_compat_chat(compat_chat_req("http://localhost:1", "k", "m", "  "))
                .unwrap_err()
                .to_string()
                .contains("prompt cannot be empty")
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
        assert_eq!(
            resolve_provider_mode(&kv_map(&[("ai.provider", "anthropic-native")])),
            Some(AiProviderMode::AnthropicNative)
        );
    }

    #[test]
    fn resolve_default_provider_keeps_vendor_when_mode_is_configured() {
        assert_eq!(
            resolve_default_provider(&kv_map(&[
                ("ai.provider", "anthropic-native"),
                ("ai.inference.provider", "groq")
            ]))
            .unwrap(),
            AiProvider::Groq
        );
    }

    #[test]
    fn auto_embed_missing_gateway_connection_fails_before_row_write() {
        let runtime = crate::RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE gateway_docs (id INT, body TEXT)")
            .expect("table");
        let err = runtime
            .execute_query("INSERT INTO gateway_docs (id, body) VALUES (1, 'hello') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Gateway/Embedding'")
            .expect_err("missing connection");
        assert!(err.to_string().contains("endpoint"), "{err}");
        assert!(runtime
            .execute_query("SELECT * FROM gateway_docs")
            .unwrap()
            .result
            .records
            .is_empty());
    }

    #[test]
    fn gateway_connections_fail_closed_when_either_part_is_missing() {
        let provider = parse_provider("red-router").expect("router");
        let no_endpoint = |key: &str| -> crate::RedDBResult<Option<String>> {
            assert!(
                !key.starts_with("red.secret."),
                "validate endpoint before reading secrets"
            );
            Ok(None)
        };
        assert!(resolve_connection(&provider, None, &no_endpoint)
            .err()
            .expect("endpoint required")
            .to_string()
            .contains("endpoint"));
        let err = resolve_connection(
            &provider,
            None,
            &kv_map(&[("ai.providers.red-router.base_url", "https://example.com/v1")]),
        )
        .err()
        .expect("key required");
        assert!(err.to_string().contains("API key"));
    }

    #[test]
    fn gateway_connections_preserve_endpoint_and_selected_credential() {
        let provider = parse_provider("openai-compat").expect("gateway");
        let conn = resolve_connection(
            &provider,
            None,
            &kv_map(&[
                (
                    "ai.providers.openai-compat.base_url",
                    "https://example.com/Gateway/v1",
                ),
                ("ai.providers.openai-compat.credential", "my-key"),
                (
                    "red.secret.ai.providers.openai-compat.tokens.my-key",
                    "synthetic-key",
                ),
            ]),
        )
        .expect("connection");
        assert_eq!(
            (conn.api_base.as_str(), conn.api_key.as_str()),
            ("https://example.com/Gateway/v1", "synthetic-key")
        );
    }

    #[test]
    fn endpoint_validation_rejects_malformed_and_credential_bearing_urls() {
        for endpoint in [
            "local",
            "ftp://example.com/v1",
            "https://",
            "https://user:pass@example.com/v1",
            "https://example.com/v1?key=secret",
            "https://example.com/v1#fragment",
        ] {
            assert!(
                validate_custom_provider_url(endpoint).is_err(),
                "{endpoint}"
            );
        }
        assert!(validate_custom_provider_url("http://127.0.0.1:8000/MyGateway/v1").is_ok());
    }

    #[test]
    fn gateway_provider_names_and_url_paths_keep_their_identity() {
        for name in ["openai-compat", "red-router"] {
            let p = parse_provider(name).expect("named gateway");
            assert_eq!((p.token(), p.default_api_base()), (name, ""));
            assert!(
                p.is_openai_compatible()
                    && p.requires_api_key()
                    && !p.default_key_env_name().contains('-')
            );
        }
        let url = "https://example.com/MyGateway/v1";
        assert_eq!(parse_provider(url).unwrap().default_api_base(), url);
    }

    #[test]
    fn implicit_credentials_reject_non_ai_secret_refs_before_reading_secret() {
        let provider = AiProvider::Custom("invalid_secret_ref_test".to_string());
        let key = ai_api_secret_ref_config_key(&provider, "default");
        let err = resolve_api_key(&provider, None, |path| {
            if path == key {
                return Ok(Some("red.secret.aes_key".to_string()));
            }
            assert_ne!(path, "red.secret.aes_key", "must not read engine secret");
            Ok(None)
        })
        .expect_err("non-AI secret ref must fail");
        assert!(err.to_string().contains("must reference"));
    }

    // ---- ADR-0068 §5 config schema (issue #1746) --------------------------

    #[test]
    fn invalid_provider_selection_does_not_fall_back_to_vendor_credentials() {
        let getter = kv_map(&[("ai.inference.provider", "typo-provider")]);
        assert!(resolve_default_provider(&getter).is_err());
        assert!(resolve_embeddings_provider(&getter).is_err());
    }

    #[test]
    fn inference_provider_ask_specific_beats_task_pointer() {
        let kv = kv_map(&[
            ("ai.ask.provider", "groq"),
            ("ai.inference.provider", "deepseek"),
        ]);
        assert_eq!(resolve_default_provider(&kv).unwrap(), AiProvider::Groq);
    }

    #[test]
    fn inference_provider_falls_through_task_pointer_then_global_default() {
        assert_eq!(
            resolve_default_provider(&kv_map(&[("ai.inference.provider", "deepseek")])).unwrap(),
            AiProvider::DeepSeek
        );
        assert_eq!(
            resolve_default_provider(&kv_map(&[("ai.default.provider", "groq")])).unwrap(),
            AiProvider::Groq
        );
        assert_eq!(
            resolve_default_provider(&empty_kv).unwrap(),
            AiProvider::OpenAi
        );
    }

    #[test]
    fn inference_model_ask_specific_beats_models_block_then_global_default() {
        assert_eq!(
            resolve_default_model(
                &AiProvider::OpenAi,
                &kv_map(&[
                    ("ai.ask.model", "gpt-ask"),
                    ("ai.providers.openai.models.inference", "gpt-block")
                ])
            ),
            "gpt-ask"
        );
        assert_eq!(
            resolve_default_model(
                &AiProvider::OpenAi,
                &kv_map(&[("ai.providers.openai.models.inference", "gpt-block")])
            ),
            "gpt-block"
        );
        assert_eq!(
            resolve_default_model(
                &AiProvider::OpenAi,
                &kv_map(&[("ai.default.model", "gpt-global")])
            ),
            "gpt-global"
        );
        assert_eq!(
            resolve_default_model(&AiProvider::OpenAi, &empty_kv),
            AiProvider::OpenAi.default_prompt_model()
        );
    }

    #[test]
    fn embeddings_provider_follows_task_pointer() {
        assert_eq!(
            resolve_embeddings_provider(&kv_map(&[("ai.embeddings.provider", "ollama")])).unwrap(),
            AiProvider::Ollama
        );
        assert_eq!(
            resolve_embeddings_provider(&empty_kv).unwrap(),
            AiProvider::OpenAi
        );
    }

    #[test]
    fn embeddings_selection_rejects_chat_only_providers_and_accepts_routers() {
        for token in ["anthropic", "groq", "deepseek"] {
            let p = parse_provider(token).unwrap();
            assert!(!p.supports_embeddings() && ensure_provider_supports_embeddings(&p).is_err());
        }
        for token in ["openrouter", "venice", "openai-compat", "red-router"] {
            assert!(ensure_provider_supports_embeddings(&parse_provider(token).unwrap()).is_ok());
        }
    }

    #[test]
    fn embeddings_provider_rejects_modality_incapable_pointer() {
        let err = resolve_embeddings_provider(&kv_map(&[("ai.embeddings.provider", "anthropic")]))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("ai.embeddings.provider")
                && err.contains("openai")
                && err.contains("no embeddings API"),
            "{err}"
        );
    }

    #[test]
    fn embeddings_provider_falls_back_to_default_provider_chain() {
        assert_eq!(
            resolve_embeddings_provider(&kv_map(&[("ai.inference.provider", "ollama")])).unwrap(),
            AiProvider::Ollama
        );
    }

    #[test]
    fn embeddings_model_block_beats_builtin() {
        assert_eq!(
            resolve_embeddings_model(
                &AiProvider::OpenAi,
                &kv_map(&[(
                    "ai.providers.openai.models.embeddings",
                    "text-embedding-custom"
                )])
            ),
            "text-embedding-custom"
        );
        assert_eq!(
            resolve_embeddings_model(&AiProvider::Ollama, &empty_kv),
            AiProvider::Ollama.default_embedding_model()
        );
    }

    #[test]
    fn base_url_reads_provider_block_key() {
        assert_eq!(
            AiProvider::OpenAi
                .resolve_api_base_checked(&kv_map(&[(
                    "ai.providers.openai.base_url",
                    "https://proxy.example/v1"
                )]))
                .unwrap(),
            "https://proxy.example/v1"
        );
    }

    #[test]
    fn removed_config_keys_rejected_naming_replacements() {
        assert!(
            validate_ai_config_key_on_write("ai.openai.default.base_url")
                .unwrap_err()
                .to_string()
                .contains("ai.providers.<provider>.base_url")
        );
        for valid in [
            "ai.default.provider",
            "ai.default.model",
            "ai.inference.provider",
            "ai.providers.openai.base_url",
            "acme.some.other.key",
        ] {
            assert!(validate_ai_config_key_on_write(valid).is_ok(), "{valid}");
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
        assert_eq!(resolve_ask_planner_model(&empty_kv, "fallback"), "fallback");
        assert_eq!(resolve_ask_effort(&empty_kv), None);
    }

    #[tokio::test]
    async fn anthropic_prompt_async_rejects_empty_api_key() {
        let transport = crate::runtime::ai::transport::AiTransport::new(Default::default());
        let err = anthropic_prompt_async(
            &transport,
            AnthropicPromptRequest {
                api_key: "  ".to_string(),
                model: "claude-3-5-haiku-latest".to_string(),
                prompt: "hello".to_string(),
                temperature: None,
                max_output_tokens: None,
                api_base: "https://api.anthropic.com/v1".to_string(),
                anthropic_version: DEFAULT_ANTHROPIC_VERSION.to_string(),
            },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("API key cannot be empty"));
    }
}

// ============================================================================
// Provider & Credential Resolution (shared between HTTP, gRPC, and runtime)
// ============================================================================

/// AI provider identifier.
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

    pub fn default_prompt_model(&self) -> &str {
        match self {
            Self::OpenAi => DEFAULT_OPENAI_PROMPT_MODEL,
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
            Self::Custom(_) | Self::OpenAiCompat | Self::RedRouter => DEFAULT_OPENAI_PROMPT_MODEL,
        }
    }

    pub fn prompt_model_env_name(&self) -> String {
        format!(
            "REDDB_{}_PROMPT_MODEL",
            self.token().replace('-', "_").to_ascii_uppercase()
        )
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
        format!(
            "REDDB_{}_API_BASE",
            self.token().replace('-', "_").to_ascii_uppercase()
        )
    }

    pub fn default_key_env_name(&self) -> String {
        format!(
            "REDDB_{}_API_KEY",
            self.token().replace('-', "_").to_ascii_uppercase()
        )
    }

    pub fn alias_key_env_name(&self, alias: &str) -> String {
        let normalized = normalize_alias_token(alias);
        format!(
            "REDDB_{}_API_KEY_{normalized}",
            self.token().replace('-', "_").to_ascii_uppercase()
        )
    }

    pub fn resolve_api_base(&self) -> String {
        if let Ok(value) = std::env::var(self.api_base_env_name()) {
            let value = value.trim().to_string();
            if !value.is_empty() {
                return value;
            }
        }
        self.default_api_base().to_string()
    }

    /// Resolve and validate the endpoint before any provider credential is read.
    pub fn resolve_api_base_checked<F>(&self, kv_getter: &F) -> crate::RedDBResult<String>
    where
        F: Fn(&str) -> crate::RedDBResult<Option<String>>,
    {
        let endpoint = match std::env::var(self.api_base_env_name()) {
            Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
            _ => kv_getter(&provider_base_url_key(self))?
                .filter(|value| !value.trim().is_empty())
                .map(|value| value.trim().to_string())
                .unwrap_or_else(|| self.default_api_base().to_string()),
        };
        if !matches!(self, Self::Local) {
            if endpoint.is_empty() {
                return Err(crate::RedDBError::Query(format!(
                    "missing {} endpoint; set {} or '{}' alongside the API key",
                    self.token(),
                    self.api_base_env_name(),
                    provider_base_url_key(self),
                )));
            }
            validate_custom_provider_url(&endpoint)?;
        }
        Ok(endpoint)
    }

    /// Gateways have no trusted built-in endpoint; registration requires the pair.
    pub fn requires_explicit_endpoint(&self) -> bool {
        matches!(self, Self::OpenAiCompat | Self::RedRouter | Self::Custom(_))
    }

    /// Whether this provider uses the OpenAI-compatible API format.
    pub fn is_openai_compatible(&self) -> bool {
        matches!(
            self,
            Self::OpenAi
                | Self::Groq
                | Self::OpenRouter
                | Self::OpenAiCompat
                | Self::RedRouter
                | Self::Together
                | Self::Venice
                | Self::Ollama
                | Self::DeepSeek
                | Self::MiniMax
                | Self::Custom(_)
        )
    }

    /// Whether this provider requires an API key (Ollama/Local don't).
    pub fn requires_api_key(&self) -> bool {
        !matches!(self, Self::Ollama | Self::Local)
    }

    /// Embeddings routing and policy validation share one modality matrix.
    pub fn supports_embeddings(&self) -> bool {
        crate::runtime::ai::provider_capabilities::Modalities::for_provider(self.token()).embed
    }
}

/// Parse a provider string into AiProvider.
pub fn parse_provider(name: &str) -> crate::RedDBResult<AiProvider> {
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
        other => {
            // Treat as custom provider if it looks like a URL
            if other.starts_with("http://") || other.starts_with("https://") {
                validate_custom_provider_url(name)?;
                Ok(AiProvider::Custom(name.to_string()))
            } else {
                Err(crate::RedDBError::Query(format!(
                    "unsupported AI provider '{other}'; expected: openai, anthropic, groq, \
                     openrouter, openai-compat, red-router, together, venice, ollama, deepseek, minimax, huggingface, local"
                )))
            }
        }
    }
}

// ============================================================================
// AI config schema (ADR-0068 §5) — clean break
//
//   ai.default.{provider,model}       # global fallbacks
//   ai.ask.{provider,model,planner_model,effort,max_plan_steps}
//   ai.providers.<provider>.base_url
//   ai.providers.<provider>.models.{inference,embeddings}
//   ai.inference.provider   # task pointer: who generates
//   ai.embeddings.provider  # task pointer: who embeds
//
// Resolution order for any AI call:
//   ASK-specific config -> task pointer -> pointed provider's models block
//   -> provider built-in default.
//
// The old per-alias `ai.<provider>.<alias>.base_url` base-URL shape is
// removed and rejected on write; there is no deprecation window.
// ============================================================================

/// Providers that can serve embeddings, listed for didactic errors.
pub const EMBEDDING_CAPABLE_PROVIDERS: &str =
    "openai, ollama, openrouter, openai-compat, red-router, together, venice, minimax, huggingface, local";

/// KV key for a provider's base URL under the new schema.
pub fn provider_base_url_key(provider: &AiProvider) -> String {
    format!("ai.providers.{}.base_url", provider.token())
}

/// KV key for a provider's per-modality model under the new schema.
/// `modality` is `"inference"` or `"embeddings"`.
pub fn provider_models_key(provider: &AiProvider, modality: &str) -> String {
    format!("ai.providers.{}.models.{modality}", provider.token())
}

/// Reject an AI config key that was removed in the ADR-0068 clean break,
/// naming the replacement key. Called from the `SET CONFIG` write path so
/// operators cannot silently persist a key nothing reads. Returns `Ok(())`
/// for every key that is still valid (including non-AI keys).
pub fn validate_ai_config_key_on_write(key: &str) -> crate::RedDBResult<()> {
    let key = key.trim();
    // Old per-alias base-URL shape: ai.<provider>.<alias>.base_url
    // (anything under ai.* ending in .base_url that is NOT the
    // new ai.providers.<provider>.base_url form).
    if key.starts_with("ai.") && key.ends_with(".base_url") && !key.starts_with("ai.providers.") {
        return Err(crate::RedDBError::Query(format!(
            "AI config key '{key}' uses the removed per-credential base-URL shape; set \
             'ai.providers.<provider>.base_url' instead (ADR-0068 clean break)"
        )));
    }
    Ok(())
}

/// Resolve the inference (generation) provider. Precedence:
/// 1. `REDDB_AI_PROVIDER` env var.
/// 2. ASK-specific config `ai.ask.provider`.
/// 3. Inference task pointer `ai.inference.provider`.
/// 4. Global default `ai.default.provider`.
/// 5. Legacy wire-protocol mode selector when no provider was selected.
/// 6. Falls back to OpenAI.
pub fn resolve_default_provider<F>(kv_getter: &F) -> crate::RedDBResult<AiProvider>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    if let Ok(value) = std::env::var("REDDB_AI_PROVIDER") {
        if !value.trim().is_empty() {
            return parse_provider(&value);
        }
    }
    for key in [
        "ai.ask.provider",
        "ai.inference.provider",
        "ai.default.provider",
    ] {
        if let Some(value) = kv_getter(key)? {
            if !value.trim().is_empty() {
                return parse_provider(&value);
            }
        }
    }
    Ok(resolve_provider_mode(kv_getter)
        .map(provider_mode_to_provider)
        .unwrap_or(AiProvider::OpenAi))
}

/// Resolve the inference (generation) model for `provider`. Precedence:
/// 1. `REDDB_AI_MODEL` env var.
/// 2. Provider-specific prompt-model env var.
/// 3. ASK-specific config `ai.ask.model`.
/// 4. Provider models block `…providers.<p>.models.inference`.
/// 5. Global default `ai.default.model`.
/// 6. Provider built-in default prompt model.
pub fn resolve_default_model<F>(provider: &AiProvider, kv_getter: &F) -> String
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    // 1. Env var
    if let Ok(value) = std::env::var("REDDB_AI_MODEL") {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    // 2. Provider-specific env var
    if let Ok(value) = std::env::var(provider.prompt_model_env_name()) {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    // 3. ASK-specific config, then 4. provider models block.
    for key in [
        "ai.ask.model".to_string(),
        provider_models_key(provider, "inference"),
        "ai.default.model".to_string(),
    ] {
        if let Ok(Some(value)) = kv_getter(&key) {
            let value = value.trim().to_string();
            if !value.is_empty() {
                return value;
            }
        }
    }
    provider.default_prompt_model().to_string()
}

/// Resolve the embeddings provider. Precedence:
/// 1. `REDDB_AI_EMBEDDINGS_PROVIDER` env var (embeddings-specific override).
/// 2. `ai.embeddings.provider` task pointer.
/// 3. Fall back to the general default provider — [`resolve_default_provider`]
///    honours `REDDB_AI_PROVIDER`, the wire-protocol mode selector, and the
///    ASK/inference chain — so a deployment that only sets a single global
///    provider (e.g. `REDDB_AI_PROVIDER=local`) still embeds through it.
///
/// Fails with a didactic error — naming the embeddings pointer and the capable
/// providers — when the resolved provider has no embeddings API, rather than
/// silently re-routing (ADR-0068 §5; the Anthropic case generalized).
pub fn resolve_embeddings_provider<F>(kv_getter: &F) -> crate::RedDBResult<AiProvider>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    let provider = if let Some(value) = std::env::var("REDDB_AI_EMBEDDINGS_PROVIDER")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        parse_provider(&value)?
    } else if let Some(value) = kv_getter("ai.embeddings.provider")?
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        parse_provider(&value)?
    } else {
        // No embeddings-specific override: follow the general default
        // provider so the historical global `REDDB_AI_PROVIDER` selector
        // keeps driving embeddings when the task pointer is unset.
        resolve_default_provider(kv_getter)?
    };
    ensure_provider_supports_embeddings(&provider)?;
    Ok(provider)
}

/// Fail with a didactic error when `provider` cannot serve embeddings.
pub fn ensure_provider_supports_embeddings(provider: &AiProvider) -> crate::RedDBResult<()> {
    if provider.supports_embeddings() {
        return Ok(());
    }
    Err(crate::RedDBError::Query(format!(
        "the embeddings task pointer 'ai.embeddings.provider' names '{}', which \
         has no embeddings API. Point it at a capable provider ({}) — RedDB never silently \
         re-routes embeddings to a different provider than the one you named.",
        provider.token(),
        EMBEDDING_CAPABLE_PROVIDERS
    )))
}

/// Resolve the embeddings model for `provider`. Precedence:
/// 1. Provider-specific `REDDB_<P>_EMBEDDING_MODEL` env var.
/// 2. `REDDB_OPENAI_EMBEDDING_MODEL` env var (legacy shared override).
/// 3. Provider models block `…providers.<p>.models.embeddings`.
/// 4. General `REDDB_AI_MODEL` env var (historical global model selector).
/// 5. Provider built-in default embedding model.
///
/// The embeddings-specific sources (1–3) outrank the general `REDDB_AI_MODEL`
/// selector so an explicit embeddings model always wins; `REDDB_AI_MODEL`
/// only fills in for the built-in default, which is what keeps a
/// single-global-config deployment (`REDDB_AI_PROVIDER`+`REDDB_AI_MODEL`)
/// routing text embeddings through the named model.
pub fn resolve_embeddings_model<F>(provider: &AiProvider, kv_getter: &F) -> String
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    if let Ok(value) = std::env::var(format!(
        "REDDB_{}_EMBEDDING_MODEL",
        provider.token().replace('-', "_").to_ascii_uppercase()
    )) {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    if let Ok(value) = std::env::var("REDDB_OPENAI_EMBEDDING_MODEL") {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    if let Ok(Some(value)) = kv_getter(&provider_models_key(provider, "embeddings")) {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    if let Ok(value) = std::env::var("REDDB_AI_MODEL") {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    provider.default_embedding_model().to_string()
}

/// Resolve the ASK planner model (`ai.ask.planner_model`),
/// falling back to `fallback_model` (typically the resolved ASK model).
/// Inert until the ASK planner slice consumes it.
pub fn resolve_ask_planner_model<F>(kv_getter: &F, fallback_model: &str) -> String
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    if let Ok(Some(value)) = kv_getter("ai.ask.planner_model") {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return value;
        }
    }
    fallback_model.to_string()
}

/// Resolve the ASK planner effort (`ai.ask.effort`) if set.
/// Inert until the ASK planner slice consumes it.
pub fn resolve_ask_effort<F>(kv_getter: &F) -> Option<String>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    if let Ok(Some(value)) = kv_getter("ai.ask.effort") {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return Some(value);
        }
    }
    None
}

/// Resolve default provider + model from runtime KV store.
pub fn resolve_defaults_from_runtime(
    runtime: &crate::runtime::RedDBRuntime,
) -> crate::RedDBResult<(AiProvider, String)> {
    use crate::application::ports::RuntimeEntityPort;
    let kv_getter = |key: &str| -> crate::RedDBResult<Option<String>> {
        match runtime.red_config_entry(key)? {
            Some((reddb_types::Value::Text(s), _)) => Ok(Some(s.to_string())),
            _ => Ok(None),
        }
    };
    let provider = resolve_default_provider(&kv_getter)?;
    let model = resolve_default_model(&provider, &kv_getter);
    Ok((provider, model))
}

pub fn resolve_prompt_model_from_runtime(
    runtime: &crate::runtime::RedDBRuntime,
    provider: &AiProvider,
    explicit: Option<&str>,
) -> String {
    use crate::application::ports::RuntimeEntityPort;
    if let Some(model) = explicit {
        return model.to_string();
    }
    resolve_default_model(provider, &|key| match runtime.red_config_entry(key)? {
        Some((reddb_types::Value::Text(value), _)) => Ok(Some(value.to_string())),
        _ => Ok(None),
    })
}

/// Resolve the ASK planner model from runtime KV (`ai.ask.planner_model`),
/// falling back to `fallback_model` — the resolved synthesis/ASK model — when
/// no planner model is configured (ADR 0068 §3). Lets a cheap/fast model plan
/// while the user-chosen model synthesizes.
pub fn resolve_ask_planner_model_from_runtime(
    runtime: &crate::runtime::RedDBRuntime,
    fallback_model: &str,
) -> String {
    use crate::application::ports::RuntimeEntityPort;
    let kv_getter = |key: &str| -> crate::RedDBResult<Option<String>> {
        match runtime.red_config_entry(key)? {
            Some((reddb_types::Value::Text(s), _)) => Ok(Some(s.to_string())),
            _ => Ok(None),
        }
    };
    resolve_ask_planner_model(&kv_getter, fallback_model)
}

/// Resolve the default provider and model for runtime semantic search.
pub fn resolve_defaults_from_runtime_port<
    P: crate::application::ports::RuntimeEntityPort + ?Sized,
>(
    runtime: &P,
) -> crate::RedDBResult<(AiProvider, String)> {
    let kv_getter = |key: &str| -> crate::RedDBResult<Option<String>> {
        match runtime.red_config_entry(key)? {
            Some((reddb_types::Value::Text(s), _)) => Ok(Some(s.to_string())),
            _ => Ok(None),
        }
    };
    let provider = resolve_default_provider(&kv_getter)?;
    let model = resolve_default_model(&provider, &kv_getter);
    Ok((provider, model))
}

/// Resolve the embeddings provider for an AUTO EMBED / embeddings call from
/// a runtime port. `explicit` is the `USING <provider>` override (empty when
/// none was given); when empty the embeddings task pointer drives selection.
/// A modality-incapable provider fails didactically (ADR-0068 §5).
pub fn resolve_embeddings_provider_from_runtime<
    P: crate::application::ports::RuntimeEntityPort + ?Sized,
>(
    runtime: &P,
    explicit: &str,
) -> crate::RedDBResult<AiProvider> {
    let explicit = explicit.trim();
    if !explicit.is_empty() {
        let provider = parse_provider(explicit)?;
        ensure_provider_supports_embeddings(&provider)?;
        return Ok(provider);
    }
    let kv_getter = |key: &str| -> crate::RedDBResult<Option<String>> {
        match runtime.red_config_entry(key)? {
            Some((reddb_types::Value::Text(s), _)) => Ok(Some(s.to_string())),
            _ => Ok(None),
        }
    };
    resolve_embeddings_provider(&kv_getter)
}

/// Resolve the embeddings model for `provider` from a runtime port,
/// honouring an explicit `MODEL '<name>'` override before the config
/// resolution order (env → provider models block → built-in default).
pub fn resolve_embeddings_model_from_runtime<
    P: crate::application::ports::RuntimeEntityPort + ?Sized,
>(
    runtime: &P,
    provider: &AiProvider,
    explicit: Option<&str>,
) -> String {
    if let Some(model) = explicit.map(str::trim).filter(|m| !m.is_empty()) {
        return model.to_string();
    }
    let kv_getter = |key: &str| -> crate::RedDBResult<Option<String>> {
        match runtime.red_config_entry(key)? {
            Some((reddb_types::Value::Text(s), _)) => Ok(Some(s.to_string())),
            _ => Ok(None),
        }
    };
    resolve_embeddings_model(provider, &kv_getter)
}

/// Resolve an API key for a provider, **preferring the encrypted vault
/// over environment variables** (issue #1270). The env vars are a
/// bootstrap fallback so a fresh deployment can talk to a provider
/// before any key has been written to the vault.
///
/// Resolution order (issue #1745 — clean break, no deprecation window):
/// 1. Vault token path: `red.secret.ai.providers.<provider>.tokens.<alias>`
/// 2. Vault token indirected via
///    `ai.providers.<provider>.tokens.<alias>.secret_ref`
/// 3. Env fallback: `REDDB_<PROVIDER>_API_KEY[_<ALIAS>]`
///
/// With no explicit alias, use `providers.<provider>.credential`, then `default`.
/// First non-empty source wins per request.
///
/// The old vault path shape (`red.secret.ai.<provider>.<alias>.api_key`)
/// and the legacy plaintext config path (`ai.<provider>.<alias>.key`)
/// are **removed**: a credential still sitting at either is rejected with a
/// didactic error naming the new vault path to populate — never silently
/// read.
///
/// `kv_getter` receives either a `red.secret.*` path (routed to the
/// encrypted vault by [`resolve_api_key_from_runtime`]) or a
/// canonical content key from `red.config` and returns the value if found. Vault-stored keys
/// are therefore encrypted at rest and rotatable via the existing vault
/// KV path; the env vars carry no such guarantees, which is why they are
/// the fallback rather than the primary source.
pub fn resolve_api_key<F>(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    kv_getter: F,
) -> crate::RedDBResult<String>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    let configured_alias = if credential_alias.is_none() {
        kv_getter(&format!("ai.providers.{}.credential", provider.token()))?
    } else {
        None
    };
    let credential_alias = credential_alias.or(configured_alias.as_deref());
    if let Some(alias) = credential_alias
        .map(str::trim)
        .filter(|a| !a.is_empty() && *a != "default")
    {
        // 1. Vault token path (managed, encrypted at rest).
        if let Some(key) = kv_getter(&ai_api_secret_path(provider, alias))? {
            if !key.trim().is_empty() {
                return Ok(key);
            }
        }
        // 2. Vault token reachable through a configured indirection ref.
        if let Some(secret_ref) = kv_getter(&ai_api_secret_ref_config_key(provider, alias))? {
            let secret_ref = secret_ref.trim();
            // The indirection may only name an AI provider credential.
            // Pointing it at `red.secret.aes_key` or an IAM blob would send
            // engine-internal key material as a bearer to the provider URL.
            validate_ai_secret_ref(secret_ref)?;
            if let Some(key) = kv_getter(secret_ref)? {
                if !key.trim().is_empty() {
                    return Ok(key);
                }
            }
        }
        // 3. Env fallback with alias (bootstrap before vault is populated).
        if let Some(key) = resolve_key_from_env_alias(provider, alias) {
            return Ok(key);
        }
        // Clean break: a credential still sitting at a removed path is
        // rejected didactically, never silently read (issue #1745).
        reject_removed_credential_paths(provider, alias, &kv_getter)?;
        return Err(crate::RedDBError::Query(format!(
            "credential '{alias}' not found for {}. Set env {} or store it in the vault at '{}'",
            provider.token(),
            provider.alias_key_env_name(alias),
            ai_api_secret_path(provider, alias),
        )));
    }

    // 1. Vault token path (managed, encrypted at rest).
    if let Some(key) = kv_getter(&ai_api_secret_path(provider, "default"))? {
        if !key.trim().is_empty() {
            return Ok(key);
        }
    }
    // 2. Vault token reachable through a configured indirection ref.
    if let Some(secret_ref) = kv_getter(&ai_api_secret_ref_config_key(provider, "default"))? {
        let secret_ref = secret_ref.trim();
        validate_ai_secret_ref(secret_ref)?;
        if let Some(key) = kv_getter(secret_ref)? {
            if !key.trim().is_empty() {
                return Ok(key);
            }
        }
    }

    // 3. Env fallback (bootstrap before the vault is populated).
    if let Ok(value) = std::env::var(provider.default_key_env_name()) {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return Ok(value);
        }
    }

    // Clean break: reject a credential still sitting at a removed path
    // instead of silently reading it (issue #1745).
    reject_removed_credential_paths(provider, "default", &kv_getter)?;
    if !provider.requires_api_key() {
        return Ok(String::new());
    }

    Err(crate::RedDBError::Query(format!(
        "missing {} API key. Set {} or store it in the vault at '{}'",
        provider.token(),
        provider.default_key_env_name(),
        ai_api_secret_path(provider, "default"),
    )))
}

fn validate_ai_secret_ref(secret_ref: &str) -> crate::RedDBResult<()> {
    if !secret_ref
        .to_ascii_lowercase()
        .starts_with("red.secret.ai.")
    {
        return Err(crate::RedDBError::Query(format!(
            "secret_ref '{secret_ref}' must reference a vault key under red.secret.ai.*"
        )));
    }
    Ok(())
}

/// Vault token path (issue #1745): the sole credential source in the vault.
pub fn ai_api_secret_path(provider: &AiProvider, alias: &str) -> String {
    format!(
        "red.secret.ai.providers.{}.tokens.{}",
        provider.token(),
        normalize_credential_alias_path(alias)
    )
}

/// Config key holding a vault indirection ref for the token (issue #1745).
pub fn ai_api_secret_ref_config_key(provider: &AiProvider, alias: &str) -> String {
    format!(
        "ai.providers.{}.tokens.{}.secret_ref",
        provider.token(),
        normalize_credential_alias_path(alias)
    )
}

/// Removed vault path shape (`red.secret.ai.<provider>.<alias>.api_key`,
/// issue #1745). Probed ONLY to reject with a migration error — never read
/// as a credential source.
fn removed_vault_api_key_path(provider: &AiProvider, alias: &str) -> String {
    format!(
        "red.secret.ai.{}.{}.api_key",
        provider.token(),
        normalize_credential_alias_path(alias)
    )
}

/// Removed plaintext config path (`ai.<provider>.<alias>.key`,
/// issue #1745). Probed ONLY to reject with a migration error.
fn removed_plaintext_config_key(provider: &AiProvider, alias: &str) -> String {
    format!(
        "ai.{}.{}.key",
        provider.token(),
        normalize_credential_alias_path(alias)
    )
}

/// Fail with a didactic error if a credential is still parked at either of
/// the removed paths (old vault shape or legacy plaintext config). The
/// clean break forbids silently falling back to them (issue #1745).
fn reject_removed_credential_paths<F>(
    provider: &AiProvider,
    alias: &str,
    kv_getter: &F,
) -> crate::RedDBResult<()>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    let new_path = ai_api_secret_path(provider, alias);
    for removed in [
        removed_vault_api_key_path(provider, alias),
        removed_plaintext_config_key(provider, alias),
    ] {
        if let Some(value) = kv_getter(&removed)? {
            if !value.trim().is_empty() {
                return Err(crate::RedDBError::Query(format!(
                    "AI credential found at removed path '{removed}'. The AI credential vault \
                     path changed (issue #1745): store the token at '{new_path}' instead. The \
                     old vault path shape and the legacy plaintext config path are no longer read."
                )));
            }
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

fn resolve_key_from_env_alias(provider: &AiProvider, alias: &str) -> Option<String> {
    let env_name = provider.alias_key_env_name(alias);
    std::env::var(env_name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn normalize_alias_token(alias: &str) -> String {
    let mut out = String::with_capacity(alias.len());
    for character in alias.chars() {
        if character.is_ascii_alphanumeric() {
            out.push(character.to_ascii_uppercase());
        } else {
            out.push('_');
        }
    }
    while out.contains("__") {
        out = out.replace("__", "_");
    }
    out.trim_matches('_').to_string()
}

/// A validated endpoint and its resolved credential. Deliberately has no Debug
/// implementation because the credential must not appear in diagnostics.
pub struct AiConnection {
    pub api_base: String,
    pub api_key: String,
}

pub fn resolve_connection<F>(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    kv_getter: &F,
) -> crate::RedDBResult<AiConnection>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    let api_base = provider.resolve_api_base_checked(kv_getter)?;
    let api_key = resolve_api_key(provider, credential_alias, kv_getter)?;
    Ok(AiConnection { api_base, api_key })
}

pub fn resolve_connection_from_runtime(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    runtime: &crate::runtime::RedDBRuntime,
) -> crate::RedDBResult<AiConnection> {
    use crate::application::ports::RuntimeEntityPort;
    let api_base =
        provider.resolve_api_base_checked(&|key| match runtime.red_config_entry(key)? {
            Some((reddb_types::Value::Text(value), _)) => Ok(Some(value.to_string())),
            _ => Ok(None),
        })?;
    let api_key = resolve_api_key_from_runtime(provider, credential_alias, runtime)?;
    Ok(AiConnection { api_base, api_key })
}

/// Convenience: resolve API key using a RedDBRuntime's KV store.
///
/// Emits an `ai.credential.resolve` audit event so operators can answer
/// "which principal caused us to read
/// `red.secret.ai.providers.<provider>.tokens.*`?"
/// even though the read itself is performed as system (the AI subsystem
/// must always be able to fetch the key the query needs — denying it
/// would be denying the query at the wrong layer). The audit record
/// never contains the secret value.
pub fn resolve_api_key_from_runtime(
    provider: &AiProvider,
    credential_alias: Option<&str>,
    runtime: &crate::runtime::RedDBRuntime,
) -> crate::RedDBResult<String> {
    use crate::application::ports::RuntimeEntityPort;
    let configured_alias = if credential_alias.is_none() {
        match runtime.red_config_entry(&format!("ai.providers.{}.credential", provider.token()))? {
            Some((reddb_types::Value::Text(value), _)) => Some(value.to_string()),
            _ => None,
        }
    } else {
        None
    };
    let credential_alias = credential_alias.or(configured_alias.as_deref());
    let alias_for_audit = credential_alias.unwrap_or("default").to_string();
    let provider_token = provider.token().to_string();
    let audited_paths: std::cell::RefCell<Vec<(String, bool)>> =
        std::cell::RefCell::new(Vec::new());
    let result = resolve_api_key(provider, credential_alias, |kv_key| {
        if kv_key.starts_with("red.secret.") {
            let value = runtime.vault_kv_get(kv_key);
            audited_paths
                .borrow_mut()
                .push((kv_key.to_string(), value.is_some()));
            return Ok(value);
        }
        match runtime.red_config_entry(kv_key)? {
            Some((reddb_types::Value::Text(secret), _)) => {
                audited_paths.borrow_mut().push((kv_key.to_string(), true));
                Ok(Some(secret.to_string()))
            }
            Some(_) => {
                audited_paths.borrow_mut().push((kv_key.to_string(), false));
                Ok(None)
            }
            None => {
                audited_paths.borrow_mut().push((kv_key.to_string(), false));
                Ok(None)
            }
        }
    });
    let audited_paths = audited_paths.into_inner();

    let principal = crate::runtime::impl_core::current_auth_identity_for_audit()
        .map(|(user, _role)| user)
        .unwrap_or_else(|| "system".to_string());
    let outcome = if result.is_ok() { "hit" } else { "miss" };
    let target = format!("ai.credential:{provider_token}/{alias_for_audit}");
    let paths_json: Vec<crate::serde_json::Value> = audited_paths
        .iter()
        .map(|(p, hit)| {
            crate::serde_json::json!({
                "path": p,
                "hit": hit,
            })
        })
        .collect();
    let details = crate::serde_json::json!({
        "provider": provider_token,
        "alias": alias_for_audit,
        "paths_checked": paths_json,
    });
    runtime.audit_log().record(
        "ai.credential.resolve",
        &principal,
        &target,
        outcome,
        details,
    );
    result
}

// ============================================================================
// HuggingFace Inference API
// ============================================================================

/// Generate embeddings via HuggingFace Inference API.
pub fn huggingface_embeddings(
    api_key: &str,
    model: &str,
    inputs: &[String],
    api_base: &str,
) -> crate::RedDBResult<OpenAiEmbeddingResponse> {
    let url = format!("{api_base}/pipeline/feature-extraction/{model}");
    let mut embeddings = Vec::with_capacity(inputs.len());

    for input in inputs {
        let payload = crate::serde_json::json!({ "inputs": input }).to_string_compact();
        let (status, body_str) = http_post_json(&url, api_key, &[], payload, 90)
            .map_err(|e| crate::RedDBError::Query(format!("HuggingFace API error: {e}")))?;
        if !(200..300).contains(&status) {
            return Err(crate::RedDBError::Query(format!(
                "HuggingFace API error (status {status}): {body_str}"
            )));
        }
        let body: JsonValue = crate::serde_json::from_str(&body_str).map_err(|e| {
            crate::RedDBError::Query(format!("HuggingFace response parse error: {e}"))
        })?;

        // HF returns [[f32, ...]] for single input
        let vector: Vec<f32> = match &body {
            JsonValue::Array(outer) => outer
                .iter()
                .filter_map(|v| v.as_f64().map(|n| n as f32))
                .collect(),
            _ => {
                return Err(crate::RedDBError::Query(
                    "unexpected HuggingFace embedding response format".to_string(),
                ))
            }
        };
        embeddings.push(vector);
    }

    Ok(OpenAiEmbeddingResponse {
        provider: "huggingface",
        model: model.to_string(),
        embeddings,
        prompt_tokens: None,
        total_tokens: None,
    })
}

/// Generate text via HuggingFace Inference API.
pub fn huggingface_prompt(
    api_key: &str,
    model: &str,
    prompt: &str,
    temperature: Option<f32>,
    max_tokens: Option<usize>,
    api_base: &str,
) -> crate::RedDBResult<AiPromptResponse> {
    let url = format!("{api_base}/models/{model}");
    let JsonValue::Object(mut params) =
        crate::json!({ "max_new_tokens": max_tokens.unwrap_or(512) })
    else {
        unreachable!()
    };
    if let Some(t) = temperature {
        params.insert("temperature".into(), JsonValue::Number(t as f64));
    }
    let payload = crate::serde_json::json!({
        "inputs": prompt,
        "parameters": JsonValue::Object(params)
    });

    let (status, body_str) =
        http_post_json(&url, api_key, &[], payload.to_string_compact(), 120)
            .map_err(|e| crate::RedDBError::Query(format!("HuggingFace API error: {e}")))?;
    if !(200..300).contains(&status) {
        return Err(crate::RedDBError::Query(format!(
            "HuggingFace API error (status {status}): {body_str}"
        )));
    }
    let body: JsonValue = crate::serde_json::from_str(&body_str)
        .map_err(|e| crate::RedDBError::Query(format!("HuggingFace response parse error: {e}")))?;

    let output_text = match &body {
        JsonValue::Array(arr) => arr
            .first()
            .and_then(|v| v.get("generated_text"))
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string(),
        _ => body
            .get("generated_text")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string(),
    };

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

// ============================================================================
// Local model stubs (requires 'local-models' feature flag)
// ============================================================================

const LOCAL_MODELS_DISABLED_MESSAGE: &str = "local embeddings require the `local-models` feature \
flag at engine build time. Build with: cargo build --features local-models. Alternatively, use \
the 'ollama' provider with a local Ollama server.";

const LOCAL_EMBEDDINGS_NOT_IMPLEMENTED_MESSAGE: &str = "local embeddings are registered by the \
`local-models` feature, but local model artifact execution is not implemented in this slice. \
Alternatively, use the 'ollama' provider with a local Ollama server.";

const LOCAL_PROMPT_OUT_OF_SCOPE_MESSAGE: &str = "local prompt and generation are out of scope for \
the `local-models` feature; the local provider contract is embeddings-only for this slice.";

pub fn local_embeddings_unavailable_error() -> crate::RedDBError {
    if cfg!(feature = "local-models") {
        crate::RedDBError::Query(LOCAL_EMBEDDINGS_NOT_IMPLEMENTED_MESSAGE.to_string())
    } else {
        crate::RedDBError::FeatureNotEnabled(LOCAL_MODELS_DISABLED_MESSAGE.to_string())
    }
}

pub fn local_prompt_unavailable_error() -> crate::RedDBError {
    crate::RedDBError::Query(LOCAL_PROMPT_OUT_OF_SCOPE_MESSAGE.to_string())
}

/// Local embedding via candle — requires `local-models` feature.
pub fn local_embeddings(
    _model_id: &str,
    _texts: &[String],
) -> crate::RedDBResult<OpenAiEmbeddingResponse> {
    Err(local_embeddings_unavailable_error())
}

/// Local prompt via candle — requires `local-models` feature.
pub fn local_prompt(_model_id: &str, _prompt: &str) -> crate::RedDBResult<AiPromptResponse> {
    Err(local_prompt_unavailable_error())
}

// ============================================================================
// gRPC input collection — parity with HTTP /ai/embeddings
// ============================================================================

/// Collect embedding inputs from any of the three supported shapes.
///
/// * `input: "..."` — single string.
/// * `inputs: ["...", ...]` — array of strings.
/// * `source_query: "SELECT ..."` — runs a SQL query and projects
///   either the named `source_field` from each row (source_mode =
///   "row", default) or every string cell of every result row
///   (source_mode = "result").
fn grpc_collect_embedding_inputs(
    runtime: &crate::runtime::RedDBRuntime,
    payload: &JsonValue,
) -> crate::RedDBResult<Vec<String>> {
    if let Some(source_query) = payload
        .get("source_query")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return grpc_collect_inputs_from_source_query(runtime, payload, source_query);
    }

    if let Some(arr) = payload.get("inputs").and_then(|v| v.as_array()) {
        let mut out = Vec::with_capacity(arr.len());
        for (idx, v) in arr.iter().enumerate() {
            let text = v.as_str().ok_or_else(|| {
                crate::RedDBError::Query(format!("field 'inputs[{idx}]' must be a string"))
            })?;
            if text.trim().is_empty() {
                return Err(crate::RedDBError::Query(format!(
                    "field 'inputs[{idx}]' cannot be empty"
                )));
            }
            out.push(text.to_string());
        }
        if out.is_empty() {
            return Err(crate::RedDBError::Query(
                "field 'inputs' must be a non-empty array of strings".to_string(),
            ));
        }
        return Ok(out);
    }

    if let Some(single) = payload
        .get("input")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(vec![single.to_string()]);
    }

    Err(crate::RedDBError::Query(
        "provide either 'input', 'inputs', or 'source_query'".to_string(),
    ))
}

fn grpc_collect_inputs_from_source_query(
    runtime: &crate::runtime::RedDBRuntime,
    payload: &JsonValue,
    source_query: &str,
) -> crate::RedDBResult<Vec<String>> {
    let result = runtime
        .execute_query(source_query)
        .map_err(|err| crate::RedDBError::Query(format!("source_query failed: {err}")))?;

    let source_mode = payload
        .get("source_mode")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("row")
        .to_ascii_lowercase();

    let mut out: Vec<String> = Vec::new();
    match source_mode.as_str() {
        "row" => {
            let field = payload
                .get("source_field")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    crate::RedDBError::Query(
                        "field 'source_field' is required when source_mode='row'".to_string(),
                    )
                })?;
            for rec in &result.result.records {
                for (key, value) in rec.iter_fields() {
                    if key.as_ref() == field {
                        if let reddb_types::Value::Text(text) = value {
                            let trimmed = text.trim();
                            if !trimmed.is_empty() {
                                out.push(trimmed.to_string());
                            }
                        }
                    }
                }
            }
        }
        "result" => {
            for rec in &result.result.records {
                for (_, value) in rec.iter_fields() {
                    if let reddb_types::Value::Text(text) = value {
                        let trimmed = text.trim();
                        if !trimmed.is_empty() {
                            out.push(trimmed.to_string());
                        }
                    }
                }
            }
        }
        other => {
            return Err(crate::RedDBError::Query(format!(
                "field 'source_mode' must be 'row' or 'result' (got '{other}')"
            )));
        }
    }

    if out.is_empty() {
        return Err(crate::RedDBError::Query(
            "source_query produced zero non-empty text inputs".to_string(),
        ));
    }
    Ok(out)
}

// ============================================================================
// gRPC stubs — delegate to the same logic as HTTP handlers
// ============================================================================

fn embeddings_to_json(embeddings: Vec<Vec<f32>>) -> JsonValue {
    JsonValue::Array(
        embeddings
            .into_iter()
            .map(|vec| {
                JsonValue::Array(
                    vec.into_iter()
                        .map(|f| JsonValue::Number(f as f64))
                        .collect(),
                )
            })
            .collect(),
    )
}

/// gRPC embeddings — shared entrypoint that mirrors the HTTP handler.
///
/// Accepts the same JSON payload shape as `POST /ai/embeddings`:
///
/// ```json
/// { "provider": "openai", "model": "text-embedding-3-small",
///   "inputs": ["hello", "world"], "credential": "optional-alias" }
/// ```
///
/// Input shapes at parity with HTTP: `input` (single string),
/// `inputs` (array of strings), and `source_query` (SQL that the
/// runtime executes to materialise the input texts; `source_mode`
/// = `row` needs `source_collection` + `source_field`, `result`
/// uses the projected columns). Returns a JSON object with
/// `provider`, `model`, `embeddings`, `prompt_tokens`,
/// `total_tokens`. Non-OpenAI-compatible providers are rejected
/// with a clear message, matching the HTTP handler.
pub fn grpc_embeddings(
    runtime: &crate::runtime::RedDBRuntime,
    payload: &JsonValue,
) -> crate::RedDBResult<JsonValue> {
    // An explicit `provider` is honoured verbatim; when absent, the
    // embeddings task pointer drives selection (ADR-0068 §5).
    let provider = match payload
        .get("provider")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(name) => parse_provider(name)?,
        None => resolve_embeddings_provider_from_runtime(runtime, "")?,
    };
    if matches!(provider, AiProvider::Groq | AiProvider::DeepSeek) {
        ensure_provider_supports_embeddings(&provider)?;
    }
    // Routing matrix mirrors `handle_ai_embeddings`. See that function
    // for the rationale; in short: HuggingFace gets its own wire
    // shape, Anthropic fails fast (no embeddings product), and Local
    // requires a build-time feature flag.
    match &provider {
        AiProvider::Anthropic => {
            return Err(crate::RedDBError::Query(
                "Anthropic does not offer an embeddings API. \
                 Re-issue the request against an OpenAI-compatible \
                 provider (openai, ollama, openrouter, together, \
                 venice, red-router), HuggingFace, or a custom base URL — \
                 RedDB does not silently route embeddings to a \
                 different provider than the one you named."
                    .to_string(),
            ));
        }
        AiProvider::Local => {
            return grpc_embeddings_local(runtime, payload);
        }
        _ => {}
    }

    let inputs: Vec<String> = grpc_collect_embedding_inputs(runtime, payload)?;

    let explicit_model = payload.get("model").and_then(|v| v.as_str());
    let model = resolve_embeddings_model_from_runtime(runtime, &provider, explicit_model);

    let credential = payload
        .get("credential")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let AiConnection { api_key, api_base } =
        resolve_connection_from_runtime(&provider, credential.as_deref(), runtime)?;

    let dimensions = payload
        .get("dimensions")
        .and_then(|v| v.as_i64())
        .and_then(|v| usize::try_from(v).ok())
        .filter(|v| *v > 0);

    let response = match &provider {
        AiProvider::HuggingFace => huggingface_embeddings(&api_key, &model, &inputs, &api_base)?,
        _ => {
            let transport = crate::runtime::ai::transport::AiTransport::from_runtime(runtime);
            let request = OpenAiEmbeddingRequest {
                api_key,
                model,
                inputs,
                dimensions,
                api_base,
            };
            crate::runtime::ai::block_on_ai(async move {
                openai_embeddings_async(&transport, request).await
            })
            .and_then(|result| result)?
        }
    };

    let JsonValue::Object(mut obj) = crate::json!({
        "provider": response.provider,
        "model": response.model,
    }) else {
        unreachable!()
    };
    obj.insert(
        "embeddings".to_string(),
        embeddings_to_json(response.embeddings),
    );
    if let Some(pt) = response.prompt_tokens {
        obj.insert("prompt_tokens".to_string(), JsonValue::Number(pt as f64));
    }
    if let Some(tt) = response.total_tokens {
        obj.insert("total_tokens".to_string(), JsonValue::Number(tt as f64));
    }
    Ok(JsonValue::Object(obj))
}

/// gRPC local-provider embedding path (#680).
///
/// Mirrors the HTTP local path: resolves a registered+installed local
/// model, runs the runtime backend, and returns the same JSON shape
/// the HTTP handler produces (`provider`, `model`, `model_source`,
/// `model_revision`, `model_engine`, `dimensions`, `embeddings`).
/// Save-side behaviour is HTTP-only; gRPC mirrors the OpenAI-compatible
/// gRPC path which also does not persist.
fn grpc_embeddings_local(
    runtime: &crate::runtime::RedDBRuntime,
    payload: &JsonValue,
) -> crate::RedDBResult<JsonValue> {
    crate::runtime::ai::local_embedding::ensure_local_embedding_available()?;

    let model_name = payload
        .get("model")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            crate::RedDBError::Query(
                "field 'model' is required for the local provider and must be the \
                 registered local model name (see POST /ai/models)"
                    .to_string(),
            )
        })?
        .to_string();

    let inputs = grpc_collect_embedding_inputs(runtime, payload)?;
    let response = crate::runtime::ai::local_embedding::embed_local(runtime, &model_name, inputs)?;

    let JsonValue::Object(mut obj) = crate::json!({
        "provider": response.provider,
        "model": response.name,
        "model_source": response.source,
        "model_revision": response.revision,
        "model_engine": response.engine,
        "dimensions": response.dimensions,
    }) else {
        unreachable!()
    };
    obj.insert(
        "embeddings".to_string(),
        embeddings_to_json(response.embeddings),
    );
    Ok(JsonValue::Object(obj))
}

/// gRPC stub for AI prompt.
pub fn grpc_prompt(
    _runtime: &crate::runtime::RedDBRuntime,
    _payload: &JsonValue,
) -> crate::RedDBResult<JsonValue> {
    Err(crate::RedDBError::FeatureNotEnabled(
        "AI prompt via gRPC requires HTTP endpoint; use POST /ai/prompt".to_string(),
    ))
}

/// gRPC stub for AI credentials.
pub fn grpc_credentials(
    _runtime: &crate::runtime::RedDBRuntime,
    _payload: &JsonValue,
) -> crate::RedDBResult<JsonValue> {
    Err(crate::RedDBError::FeatureNotEnabled(
        "AI credentials via gRPC requires HTTP endpoint; use POST /ai/credentials".to_string(),
    ))
}

// ============================================================================
// Generic OpenAI-compatible client (issue gh-516)
//
// Thin blocking client that targets any `{api_base}/chat/completions`
// and `{api_base}/embeddings` endpoint with arbitrary auth headers.
// Existing vendor-native paths (`openai_prompt_async`,
// `anthropic_prompt_async`) remain unchanged; this exists so callers
// can talk to non-OpenAI providers that expose an OpenAI-compatible
// surface (Groq, OpenRouter, Together, Ollama, vLLM, LM Studio, ...)
// without having to register a new `AiProvider` variant.
// ============================================================================

/// Normalized usage block. Field names follow the Anthropic shape
/// (`input_tokens` / `output_tokens`) so downstream cost-accounting
/// has one canonical schema regardless of the upstream provider.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenAiCompatUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

#[derive(Debug, Clone)]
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

fn extra_header_refs(headers: &[(String, String)]) -> Vec<(&str, &str)> {
    headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

/// POST `{api_base}/chat/completions` and return a normalized response.
///
/// Errors:
/// * empty model / prompt → `RedDBError::Query`.
/// * transport / non-2xx → `RedDBError::Query` carrying the status code
///   and the provider's parsed `error.message` when available, raw body
///   otherwise.
pub fn openai_compat_chat(
    request: OpenAiCompatChatRequest,
) -> RedDBResult<OpenAiCompatChatResponse> {
    if request.model.trim().is_empty() {
        return Err(RedDBError::Query(
            "openai-compat: model cannot be empty".to_string(),
        ));
    }
    if request.prompt.trim().is_empty() {
        return Err(RedDBError::Query(
            "openai-compat: prompt cannot be empty".to_string(),
        ));
    }
    let url = format!(
        "{}/chat/completions",
        request.api_base.trim_end_matches('/')
    );
    let payload = build_openai_prompt_payload(
        &request.model,
        &request.prompt,
        request.temperature,
        request.seed,
        request.max_output_tokens,
        false,
    );
    let extra = extra_header_refs(&request.extra_headers);
    let body = post_json_checked(
        &url,
        &request.api_key,
        &extra,
        payload,
        120,
        "openai-compat transport error",
        "openai-compat chat request failed",
        true,
    )?;
    let parsed = parse_openai_prompt_response(&body, &request.model)?;
    Ok(OpenAiCompatChatResponse {
        model: parsed.model,
        output_text: parsed.output_text,
        stop_reason: parsed.stop_reason,
        usage: OpenAiCompatUsage {
            input_tokens: parsed.prompt_tokens,
            output_tokens: parsed.completion_tokens,
            total_tokens: parsed.total_tokens,
        },
    })
}

/// POST `{api_base}/embeddings` and return a normalized response.
pub fn openai_compat_embeddings(
    request: OpenAiCompatEmbeddingsRequest,
) -> RedDBResult<OpenAiCompatEmbeddingsResponse> {
    if request.model.trim().is_empty() {
        return Err(RedDBError::Query(
            "openai-compat: embedding model cannot be empty".to_string(),
        ));
    }
    if request.inputs.is_empty() {
        return Err(RedDBError::Query(
            "openai-compat: at least one input is required".to_string(),
        ));
    }
    let url = format!("{}/embeddings", request.api_base.trim_end_matches('/'));
    let payload =
        build_openai_embedding_payload(&request.model, &request.inputs, request.dimensions);
    let extra = extra_header_refs(&request.extra_headers);
    let body = post_json_checked(
        &url,
        &request.api_key,
        &extra,
        payload,
        90,
        "openai-compat transport error",
        "openai-compat embeddings request failed",
        true,
    )?;
    let parsed = parse_openai_embedding_response(&body)?;
    Ok(OpenAiCompatEmbeddingsResponse {
        model: parsed.model,
        embeddings: parsed.embeddings,
        usage: OpenAiCompatUsage {
            input_tokens: parsed.prompt_tokens,
            output_tokens: None,
            total_tokens: parsed.total_tokens,
        },
    })
}

// ============================================================================
// Provider mode selector (issue gh-516)
//
// `ai.provider` picks the wire-protocol family that engine
// consumers (currently AskPipeline) should use. This is intentionally
// distinct from `ai.default.provider`, which names a
// concrete vendor (openai, groq, ollama, ...). The mode selector
// answers the prior question of which HTTP shape to speak.
// ============================================================================

/// Wire-protocol family used by engine-side AI consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AiProviderMode {
    /// Generic OpenAI-compatible client (`POST {api_base}/chat/completions`).
    OpenAiCompat,
    /// Vendor-native OpenAI client (api.openai.com, default headers).
    OpenAiNative,
    /// Vendor-native Anthropic client (api.anthropic.com, x-api-key).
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

/// Parse a mode token. Accepts hyphen or underscore spellings.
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

/// Resolve the provider mode. Lookup chain:
/// 1. `REDDB_AI_PROVIDER_MODE` env var.
/// 2. `red.config` key `ai.provider`.
/// 3. Returns `None` so callers can fall back to their existing
///    vendor-based routing.
pub fn resolve_provider_mode<F>(kv_getter: &F) -> Option<AiProviderMode>
where
    F: Fn(&str) -> crate::RedDBResult<Option<String>>,
{
    if let Ok(value) = std::env::var("REDDB_AI_PROVIDER_MODE") {
        if let Some(mode) = parse_provider_mode(&value) {
            return Some(mode);
        }
    }
    if let Ok(Some(value)) = kv_getter("ai.provider") {
        if let Some(mode) = parse_provider_mode(&value) {
            return Some(mode);
        }
    }
    None
}

/// Map a mode to the matching [`AiProvider`] variant. `OpenAiCompat`
/// uses the named gateway provider, which requires an explicit endpoint.
pub fn provider_mode_to_provider(mode: AiProviderMode) -> AiProvider {
    match mode {
        AiProviderMode::OpenAiNative => AiProvider::OpenAi,
        AiProviderMode::AnthropicNative => AiProvider::Anthropic,
        AiProviderMode::OpenAiCompat => AiProvider::OpenAiCompat,
    }
}

/// Egress policy for `AiProvider::Custom` base URLs. The server sends the
/// resolved provider credential as a bearer to this host, so an arbitrary
/// URL is a credential-exfiltration / SSRF primitive. Rules:
///   * plaintext `http://` only for loopback hosts (local OpenAI-compatible
///     servers), `https://` everywhere else;
///   * literal private / link-local / multicast IP addresses are refused.
///
/// `REDDB_AI_ALLOW_PRIVATE_PROVIDERS=1` lifts both restrictions for
/// deployments that run providers on a private network.
pub(crate) fn validate_custom_provider_url(url: &str) -> crate::RedDBResult<()> {
    let uri = url.parse::<http::Uri>().map_err(|_| {
        crate::RedDBError::Query("AI endpoint must be an absolute http(s) URL".to_string())
    })?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.host().is_none_or(str::is_empty)
        || uri
            .authority()
            .is_some_and(|authority| authority.as_str().contains('@'))
        || uri.query().is_some()
        || url.contains('#')
    {
        return Err(crate::RedDBError::Query(
            "AI endpoint must be an absolute http(s) URL without userinfo, query or fragment"
                .to_string(),
        ));
    }
    if std::env::var("REDDB_AI_ALLOW_PRIVATE_PROVIDERS")
        .map(|v| matches!(v.trim(), "1" | "true" | "yes"))
        .unwrap_or(false)
    {
        return Ok(());
    }
    let (plaintext, rest) = match url.strip_prefix("https://") {
        Some(rest) => (false, rest),
        None => (true, url.strip_prefix("http://").unwrap_or(url)),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = if let Some(stripped) = host_port.strip_prefix('[') {
        stripped.split(']').next().unwrap_or(stripped)
    } else {
        host_port.split(':').next().unwrap_or(host_port)
    };
    let host_lower = host.to_ascii_lowercase();
    let literal_ip = host.parse::<std::net::IpAddr>().ok();
    let loopback = host_lower == "localhost"
        || host_lower.ends_with(".localhost")
        || literal_ip.is_some_and(|ip| ip.is_loopback());
    if plaintext && !loopback {
        return Err(crate::RedDBError::Query(format!(
            "custom AI provider '{url}' must use https:// (plaintext http is only allowed for loopback hosts)"
        )));
    }
    if let Some(ip) = literal_ip {
        let private = match ip {
            std::net::IpAddr::V4(v4) => {
                v4.is_private()
                    || v4.is_link_local()
                    || v4.is_broadcast()
                    || v4.is_multicast()
                    || v4.is_unspecified()
                    || (v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1]))
            }
            std::net::IpAddr::V6(v6) => {
                v6.is_multicast()
                    || v6.is_unspecified()
                    || (v6.segments()[0] & 0xfe00) == 0xfc00
                    || (v6.segments()[0] & 0xffc0) == 0xfe80
            }
        };
        if private && !loopback {
            return Err(crate::RedDBError::Query(format!(
                "custom AI provider '{url}' targets a private or link-local address; set REDDB_AI_ALLOW_PRIVATE_PROVIDERS=1 to allow"
            )));
        }
    }
    Ok(())
}
