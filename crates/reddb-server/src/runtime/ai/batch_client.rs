//! Batch embedding client — issue #275.
//!
//! Accepts a `Vec<String>`, splits into sub-batches up to `max_batch_size`,
//! sends each via `AiTransport` with retry, and reassembles results in the
//! original order. Empty texts are skipped; their positions get an empty
//! `Vec<f32>` in the output.
//!
//! Issue #277 adds optional dedup cache and text chunking.

use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use crate::ai::AiProvider;
use crate::json::{Map, Value as JsonValue};
use crate::runtime::ai::dedup_cache::{
    EmbeddingDedupCache, DEFAULT_DEDUP_LRU_SIZE, DEFAULT_DEDUP_TTL_MS,
};
use crate::runtime::ai::text_chunker::{ChunkMode, DEFAULT_MAX_TOKENS};
use crate::runtime::ai::transport::{AiHttpRequest, AiTransport, AiTransportError};
use crate::runtime::audit_log::AuditLogger;

pub const CONFIG_MAX_BATCH_SIZE: &str = "runtime.ai.embedding_max_batch_size";
pub const DEFAULT_OPENAI_MAX_BATCH: usize = 2048;
pub const DEFAULT_OTHER_MAX_BATCH: usize = 256;

/// One sub-batch worth of work.
pub struct SubBatchRequest {
    pub provider: String,
    pub api_key: String,
    pub api_base: String,
    pub model: String,
    pub inputs: Vec<String>,
}

pub struct SubBatchResponse {
    pub embeddings: Vec<Vec<f32>>,
    pub model: String,
    pub prompt_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub attempt_count: u32,
    pub total_wait_ms: u64,
}

/// Backend abstraction. Production uses `AiTransportSender`; tests use mocks.
pub trait SubBatchSender: Send + Sync {
    fn send(
        &self,
        request: SubBatchRequest,
    ) -> impl Future<Output = Result<SubBatchResponse, AiTransportError>> + Send + '_;
}

/// Production backend: routes sub-batches through `AiTransport`.
pub struct AiTransportSender {
    pub transport: AiTransport,
}

impl SubBatchSender for AiTransportSender {
    #[allow(clippy::manual_async_fn)]
    fn send(
        &self,
        request: SubBatchRequest,
    ) -> impl Future<Output = Result<SubBatchResponse, AiTransportError>> + Send + '_ {
        async move {
            let payload = crate::ai::build_embedding_payload(&request.model, &request.inputs);
            let url = format!("{}/embeddings", request.api_base.trim_end_matches('/'));
            let http_req = AiHttpRequest::post_json(request.provider.as_str(), url, payload)
                .model(request.model.clone())
                .header("authorization", format!("Bearer {}", request.api_key));

            let response = self.transport.request(http_req).await?;

            let parsed = crate::ai::parse_embedding_response(&response.body).map_err(|msg| {
                AiTransportError {
                    provider: request.provider.clone(),
                    status_code: None,
                    attempt_count: 1,
                    total_wait_ms: 0,
                    message: msg,
                }
            })?;

            Ok(SubBatchResponse {
                embeddings: parsed.embeddings,
                model: parsed.model,
                prompt_tokens: parsed.prompt_tokens,
                total_tokens: parsed.total_tokens,
                attempt_count: response.attempt_count,
                total_wait_ms: response.total_wait_ms,
            })
        }
    }
}

/// Batch embedding client.
///
/// Generic over the backend so tests can inject mocks without HTTP.
/// The default type parameter is `AiTransportSender` (production).
pub struct AiBatchClient<S = AiTransportSender> {
    sender: S,
    max_batch_size_override: Option<usize>,
    /// Optional dedup cache. None = dedup disabled (default).
    dedup_cache: Option<Arc<EmbeddingDedupCache>>,
    /// Chunk mode applied before sending. Default = Single.
    chunk_mode: ChunkMode,
    /// Max tokens per chunk (approximate: 1 token ≈ 4 bytes).
    max_tokens: usize,
    audit_log: Option<Arc<AuditLogger>>,
}

impl AiBatchClient<AiTransportSender> {
    pub fn new(transport: AiTransport) -> Self {
        Self {
            sender: AiTransportSender { transport },
            max_batch_size_override: None,
            dedup_cache: None,
            chunk_mode: ChunkMode::Single,
            max_tokens: DEFAULT_MAX_TOKENS,
            audit_log: None,
        }
    }

    pub fn from_runtime(runtime: &crate::runtime::RedDBRuntime) -> Self {
        use crate::runtime::ai::dedup_cache::{
            CONFIG_DEDUP_ENABLED, CONFIG_DEDUP_LRU_SIZE, CONFIG_DEDUP_TTL_MS,
        };
        use crate::runtime::ai::text_chunker::{CONFIG_CHUNK_MODE, CONFIG_MAX_TOKENS};
        use std::time::Duration;

        let transport = AiTransport::from_runtime(runtime);
        let dedup_enabled = runtime.config_bool(CONFIG_DEDUP_ENABLED, false);
        let dedup_cache = if dedup_enabled {
            let lru_size =
                runtime.config_u64(CONFIG_DEDUP_LRU_SIZE, DEFAULT_DEDUP_LRU_SIZE as u64) as usize;
            let ttl_ms = runtime.config_u64(CONFIG_DEDUP_TTL_MS, DEFAULT_DEDUP_TTL_MS);
            Some(Arc::new(EmbeddingDedupCache::new(
                lru_size,
                Duration::from_millis(ttl_ms),
            )))
        } else {
            None
        };
        let chunk_mode = ChunkMode::from_str(&runtime.config_string(CONFIG_CHUNK_MODE, "single"));
        let max_tokens = runtime.config_u64(CONFIG_MAX_TOKENS, DEFAULT_MAX_TOKENS as u64) as usize;

        Self {
            sender: AiTransportSender { transport },
            max_batch_size_override: None,
            dedup_cache,
            chunk_mode,
            max_tokens,
            audit_log: Some(runtime.audit_log_arc()),
        }
    }
}

impl<S: SubBatchSender> AiBatchClient<S> {
    /// Create with a custom backend (useful in tests).
    pub fn with_sender(sender: S) -> Self {
        Self {
            sender,
            max_batch_size_override: None,
            dedup_cache: None,
            chunk_mode: ChunkMode::Single,
            max_tokens: DEFAULT_MAX_TOKENS,
            audit_log: None,
        }
    }

    builder_methods! {
        /// Override the max sub-batch size (defaults per provider if not set).
        with_max_batch_size(size: usize) => max_batch_size_override = Some(size.max(1));
        /// Enable dedup cache.
        with_dedup_cache(cache: Arc<EmbeddingDedupCache>) => dedup_cache = Some(cache);
        /// Set chunk mode (Single or Multi).
        with_chunk_mode(mode: ChunkMode) => chunk_mode = mode;
        /// Set max tokens per chunk.
        with_max_tokens(max: usize) => max_tokens = max.max(1);
        with_audit_log(audit_log: Arc<AuditLogger>) => audit_log = Some(audit_log);
    }

    /// Embed `texts` in batch. Returns one `Vec<f32>` per input in order.
    /// Empty/whitespace-only inputs yield an empty `Vec<f32>` at their position
    /// without consuming a provider request slot.
    ///
    /// When dedup is enabled, previously-seen texts are served from cache and
    /// only unseen texts are sent to the provider. Duplicate texts within a
    /// single call are also deduplicated — the provider receives each unique
    /// text only once.
    ///
    /// When chunking is enabled, texts exceeding `max_tokens` are chunked;
    /// in Single mode the first chunk is sent to the provider.
    pub async fn embed_batch(
        &self,
        provider: &AiProvider,
        model: &str,
        api_key: &str,
        texts: Vec<String>,
    ) -> Result<Vec<Vec<f32>>, AiTransportError> {
        self.embed_batch_at(
            provider,
            model,
            api_key,
            &provider.resolve_api_base(),
            texts,
        )
        .await
    }

    /// Embed using an already resolved connection rather than re-resolving its endpoint.
    pub async fn embed_batch_at(
        &self,
        provider: &AiProvider,
        model: &str,
        api_key: &str,
        api_base: &str,
        texts: Vec<String>,
    ) -> Result<Vec<Vec<f32>>, AiTransportError> {
        if texts.is_empty() {
            return Ok(vec![]);
        }

        let max_batch = self
            .max_batch_size_override
            .unwrap_or_else(|| default_max_batch_size(provider));
        let cache_scope = [provider.token(), api_base, model, api_key];
        let started = Instant::now();
        let mut local_dedup_hits = 0u64;
        let mut any_chunked = false;
        let mut retries_total = 0u64;
        let mut total_wait_ms = 0u64;
        let mut prompt_tokens_total = 0u64;
        let mut total_tokens_total = 0u64;

        // Step 1: apply chunking — each text → representative text to embed.
        // In Single mode this is the first (or only) chunk.
        let mut chunked_texts: Vec<String> = Vec::with_capacity(texts.len());
        for t in &texts {
            let chunks = crate::runtime::ai::text_chunker::chunk(t, self.max_tokens);
            if chunks.len() > 1 {
                any_chunked = true;
            }
            let chosen = crate::runtime::ai::text_chunker::apply_mode(chunks, self.chunk_mode);
            chunked_texts.push(chosen.into_iter().next().unwrap_or_default());
        }

        // Step 2: check dedup cache and collect unique provider misses.
        // result[i] = Some(embedding) when resolved, None when pending.
        let mut result: Vec<Option<Vec<f32>>> = vec![None; texts.len()];

        // unique_texts_to_embed: insertion-ordered unique texts that need a
        // provider call. text → index in unique_texts_to_embed.
        let mut unique_text_index: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        let mut unique_texts_to_embed: Vec<String> = Vec::new();

        // For each input, map position → unique_texts index (for fan-out later).
        let mut pos_to_unique: Vec<Option<usize>> = vec![None; texts.len()];

        for (i, text) in chunked_texts.iter().enumerate() {
            if text.trim().is_empty() {
                result[i] = Some(vec![]);
                continue;
            }
            // Cache lookup (covers both warm cache and intra-batch duplicates
            // that were already cached in a prior iteration of this loop after
            // the provider returned).
            if let Some(cache) = &self.dedup_cache {
                if let Some(cached) = cache.get_scoped(&cache_scope, text) {
                    local_dedup_hits = local_dedup_hits.saturating_add(1);
                    result[i] = Some(cached);
                    continue;
                }
            }
            // Dedup within this batch: if text already queued, reuse its slot.
            let unique_idx = if let Some(&existing) = unique_text_index.get(text.as_str()) {
                existing
            } else {
                let idx = unique_texts_to_embed.len();
                unique_text_index.insert(text.clone(), idx);
                unique_texts_to_embed.push(text.clone());
                idx
            };
            pos_to_unique[i] = Some(unique_idx);
        }

        // Step 3: send unique_texts_to_embed in sub-batches.
        let mut unique_embeddings: Vec<Vec<f32>> = vec![vec![]; unique_texts_to_embed.len()];

        for chunk in unique_texts_to_embed.chunks(max_batch) {
            crate::runtime::ai::metrics::record_batch_size(provider.token(), chunk.len());
            // Determine the start index of this chunk within unique_texts_to_embed.
            // (We need this to write results back into unique_embeddings.)
            let chunk_start = {
                // chunk is a subslice of unique_texts_to_embed; compute offset.
                let base = unique_texts_to_embed.as_ptr();
                let ptr = chunk.as_ptr();
                (ptr as usize - base as usize) / std::mem::size_of::<String>()
            };

            let request = SubBatchRequest {
                provider: provider.token().to_string(),
                api_key: api_key.to_string(),
                api_base: api_base.to_string(),
                model: model.to_string(),
                inputs: chunk.to_vec(),
            };

            let response = match self.sender.send(request).await {
                Ok(response) => response,
                Err(err) => {
                    self.record_error_audit(provider.token(), &err);
                    return Err(err);
                }
            };
            retries_total =
                retries_total.saturating_add(u64::from(response.attempt_count.saturating_sub(1)));
            total_wait_ms = total_wait_ms.saturating_add(response.total_wait_ms);
            if let Some(tokens) = response.prompt_tokens {
                prompt_tokens_total = prompt_tokens_total.saturating_add(tokens);
            }
            if let Some(tokens) = response.total_tokens {
                total_tokens_total = total_tokens_total.saturating_add(tokens);
            }
            let token_metric = response
                .prompt_tokens
                .unwrap_or(0)
                .saturating_add(response.total_tokens.unwrap_or(0));
            crate::runtime::ai::metrics::record_tokens(
                provider.token(),
                &response.model,
                token_metric,
            );
            let embeddings = response.embeddings;

            if embeddings.len() != chunk.len() {
                let err = AiTransportError {
                    provider: provider.token().to_string(),
                    status_code: None,
                    attempt_count: 0,
                    total_wait_ms: 0,
                    message: format!(
                        "provider returned {} embeddings for {} inputs",
                        embeddings.len(),
                        chunk.len()
                    ),
                };
                self.record_error_audit(provider.token(), &err);
                return Err(err);
            }

            for (j, embedding) in embeddings.into_iter().enumerate() {
                let unique_idx = chunk_start + j;
                // Insert into dedup cache
                if let Some(cache) = &self.dedup_cache {
                    cache.insert_scoped(
                        &cache_scope,
                        &unique_texts_to_embed[unique_idx],
                        embedding.clone(),
                    );
                }
                unique_embeddings[unique_idx] = embedding;
            }
        }

        // Step 4: fan-out unique_embeddings back to result positions.
        for (i, unique_idx_opt) in pos_to_unique.into_iter().enumerate() {
            if let Some(unique_idx) = unique_idx_opt {
                result[i] = Some(unique_embeddings[unique_idx].clone());
            }
        }

        self.record_batch_audit(BatchAudit {
            provider: provider.token(),
            model,
            batch_size: texts.len(),
            total_tokens: total_tokens_total,
            duration_ms: millis_u64(started.elapsed()),
            retries: retries_total,
            dedup_hits: local_dedup_hits,
            chunked: any_chunked,
            total_wait_ms,
            prompt_tokens: prompt_tokens_total,
        });

        Ok(result.into_iter().map(|v| v.unwrap_or_default()).collect())
    }

    fn record_batch_audit(&self, audit: BatchAudit<'_>) {
        tracing::info!(
            target: "reddb::developer",
            provider = audit.provider,
            model = audit.model,
            batch_size = audit.batch_size,
            total_tokens = audit.total_tokens,
            duration_ms = audit.duration_ms,
            retries = audit.retries,
            dedup_hits = audit.dedup_hits,
            chunked = audit.chunked,
            "ai embedding batch completed"
        );

        let Some(audit_log) = &self.audit_log else {
            return;
        };
        let details = json_obj([
            ("provider", JsonValue::String(audit.provider.to_string())),
            ("model", JsonValue::String(audit.model.to_string())),
            ("batch_size", JsonValue::Number(audit.batch_size as f64)),
            ("total_tokens", JsonValue::Number(audit.total_tokens as f64)),
            ("duration_ms", JsonValue::Number(audit.duration_ms as f64)),
            ("retries", JsonValue::Number(audit.retries as f64)),
            ("dedup_hits", JsonValue::Number(audit.dedup_hits as f64)),
            ("chunked", JsonValue::Bool(audit.chunked)),
            (
                "total_wait_ms",
                JsonValue::Number(audit.total_wait_ms as f64),
            ),
            (
                "prompt_tokens",
                JsonValue::Number(audit.prompt_tokens as f64),
            ),
        ]);
        audit_log.record(
            "ai/embedding_batch",
            "system",
            audit.provider,
            "ok",
            details,
        );
    }

    fn record_error_audit(&self, provider: &str, err: &AiTransportError) {
        tracing::warn!(
            target: "reddb::developer",
            provider = provider,
            status_code = err.status_code.unwrap_or(0),
            attempt_count = err.attempt_count,
            total_wait_ms = err.total_wait_ms,
            "ai embedding provider error"
        );

        let Some(audit_log) = &self.audit_log else {
            return;
        };
        let details = json_obj([
            ("provider", JsonValue::String(provider.to_string())),
            (
                "status_code",
                err.status_code
                    .map_or(JsonValue::Null, |s| JsonValue::Number(s as f64)),
            ),
            ("attempt_count", JsonValue::Number(err.attempt_count as f64)),
            ("total_wait_ms", JsonValue::Number(err.total_wait_ms as f64)),
        ]);
        audit_log.record("ai/embedding_error", "system", provider, "error", details);
    }
}

fn json_obj<const N: usize>(entries: [(&'static str, JsonValue); N]) -> JsonValue {
    let mut map = Map::new();
    for (k, v) in entries {
        map.insert(k.to_string(), v);
    }
    JsonValue::Object(map)
}

struct BatchAudit<'a> {
    provider: &'a str,
    model: &'a str,
    batch_size: usize,
    total_tokens: u64,
    duration_ms: u64,
    retries: u64,
    dedup_hits: u64,
    chunked: bool,
    total_wait_ms: u64,
    prompt_tokens: u64,
}

fn millis_u64(duration: std::time::Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

fn default_max_batch_size(provider: &AiProvider) -> usize {
    match provider {
        AiProvider::OpenAi
        | AiProvider::OpenRouter
        | AiProvider::OpenAiCompat
        | AiProvider::RedRouter
        | AiProvider::Together
        | AiProvider::Venice
        | AiProvider::Groq
        | AiProvider::DeepSeek
        | AiProvider::Custom(_) => DEFAULT_OPENAI_MAX_BATCH,
        _ => DEFAULT_OTHER_MAX_BATCH,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    struct MockSender {
        call_count: Arc<AtomicUsize>,
        dims: usize,
        encode_call_idx: bool,
    }

    impl SubBatchSender for MockSender {
        fn send(
            &self,
            req: SubBatchRequest,
        ) -> impl Future<Output = Result<SubBatchResponse, AiTransportError>> + Send + '_ {
            let (n, dims, enc, call) = (
                req.inputs.len(),
                self.dims,
                self.encode_call_idx,
                self.call_count.fetch_add(1, Ordering::SeqCst),
            );
            async move {
                Ok(SubBatchResponse {
                    embeddings: (0..n)
                        .map(|_| {
                            if enc {
                                vec![call as f32]
                            } else {
                                vec![0.1f32; dims]
                            }
                        })
                        .collect(),
                    model: req.model,
                    prompt_tokens: Some(n as u64),
                    total_tokens: Some(n as u64),
                    attempt_count: 1,
                    total_wait_ms: 0,
                })
            }
        }
    }

    fn mock_client(dims: usize) -> (AiBatchClient<MockSender>, Arc<AtomicUsize>) {
        let c = Arc::new(AtomicUsize::new(0));
        (
            AiBatchClient::with_sender(MockSender {
                call_count: Arc::clone(&c),
                dims,
                encode_call_idx: false,
            }),
            c,
        )
    }

    #[tokio::test]
    async fn embed_three_texts_returns_three_vectors() {
        let (client, _) = mock_client(3);
        let res = client
            .embed_batch(
                &AiProvider::OpenAi,
                "model",
                "key",
                vec!["a".into(), "b".into(), "c".into()],
            )
            .await
            .unwrap();
        assert_eq!(res.len(), 3);
        assert!(res.iter().all(|v| v.len() == 3));
    }

    #[tokio::test]
    async fn embed_empty_input_zero_requests() {
        let (client, counter) = mock_client(3);
        assert!(client
            .embed_batch(&AiProvider::OpenAi, "model", "key", vec![])
            .await
            .unwrap()
            .is_empty());
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn embed_1000_inputs_single_request_openai() {
        let (client, counter) = mock_client(4);
        let texts = (0..1000).map(|i| format!("text {i}")).collect();
        assert_eq!(
            client
                .embed_batch(&AiProvider::OpenAi, "model", "key", texts)
                .await
                .unwrap()
                .len(),
            1000
        );
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn embed_splits_when_over_max_batch() {
        let (client, counter) = mock_client(2);
        let texts = (0..7).map(|i| format!("t{i}")).collect();
        assert_eq!(
            client
                .with_max_batch_size(3)
                .embed_batch(&AiProvider::OpenAi, "model", "key", texts)
                .await
                .unwrap()
                .len(),
            7
        );
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn embed_records_batch_size_and_token_metrics() {
        let (client, _) = mock_client(2);
        let provider = AiProvider::Custom("test_batch_metrics_provider".into());
        let _ = client
            .with_max_batch_size(2)
            .embed_batch(
                &provider,
                "test-batch-metrics-model",
                "key",
                vec!["a".into(), "b".into(), "c".into()],
            )
            .await
            .unwrap();
        let mut body = String::new();
        crate::runtime::ai::metrics::render_ai_metrics(&mut body);
        assert!(
            body.contains(
                r#"reddb_ai_embedding_batch_size_count{provider="test_batch_metrics_provider"} 2"#
            ),
            "{body}"
        );
        assert!(body.contains(r#"reddb_ai_text_tokens_total{provider="test_batch_metrics_provider",model="test-batch-metrics-model"} 6"#), "{body}");
    }

    #[tokio::test]
    async fn embed_empty_strings_skipped_positions_preserved() {
        let (client, counter) = mock_client(2);
        let res = client
            .embed_batch(
                &AiProvider::OpenAi,
                "model",
                "key",
                vec!["".into(), "hello".into(), "  ".into(), "world".into()],
            )
            .await
            .unwrap();
        assert_eq!(
            (
                res.len(),
                res[0].is_empty(),
                res[1].len(),
                res[2].is_empty(),
                res[3].len()
            ),
            (4, true, 2, true, 2)
        );
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn embed_error_propagated() {
        struct ErrorSender;
        impl SubBatchSender for ErrorSender {
            fn send(
                &self,
                req: SubBatchRequest,
            ) -> impl Future<Output = Result<SubBatchResponse, AiTransportError>> + Send + '_
            {
                async move {
                    Err(AiTransportError {
                        provider: req.provider,
                        status_code: Some(500),
                        attempt_count: 3,
                        total_wait_ms: 2000,
                        message: "server error".into(),
                    })
                }
            }
        }
        let err = AiBatchClient::with_sender(ErrorSender)
            .embed_batch(&AiProvider::OpenAi, "model", "key", vec!["text".into()])
            .await
            .unwrap_err();
        assert_eq!((err.status_code, err.attempt_count), (Some(500), 3));
    }

    #[tokio::test]
    async fn embed_writes_structured_audit_line_when_logger_attached() {
        let (client, _) = mock_client(2);
        let dir = tempfile::tempdir().unwrap();
        let audit_log = Arc::new(AuditLogger::with_max_bytes(
            dir.path().join(".audit.log"),
            1024 * 1024,
        ));
        let provider = AiProvider::Custom("test_audit_provider".into());
        let _ = client
            .with_audit_log(Arc::clone(&audit_log))
            .embed_batch(
                &provider,
                "test-audit-model",
                "key",
                vec!["alpha".into(), "beta".into()],
            )
            .await
            .unwrap();
        assert!(audit_log.wait_idle(Duration::from_secs(2)));
        let body = std::fs::read_to_string(audit_log.path()).unwrap();
        for needle in [
            r#""action":"ai/embedding_batch""#,
            r#""provider":"test_audit_provider""#,
            r#""model":"test-audit-model""#,
            r#""batch_size":2"#,
            r#""total_tokens":2"#,
            r#""duration_ms""#,
            r#""retries":0"#,
            r#""dedup_hits":0"#,
            r#""chunked":false"#,
        ] {
            assert!(body.contains(needle), "{needle}: {body}");
        }
    }

    #[tokio::test]
    async fn embed_order_preserved_across_batches() {
        let c = Arc::new(AtomicUsize::new(0));
        let client = AiBatchClient::with_sender(MockSender {
            call_count: Arc::clone(&c),
            dims: 1,
            encode_call_idx: true,
        })
        .with_max_batch_size(3);
        let res = client
            .embed_batch(
                &AiProvider::OpenAi,
                "model",
                "key",
                (0..5).map(|i| format!("t{i}")).collect(),
            )
            .await
            .unwrap();
        assert_eq!((res.len(), c.load(Ordering::SeqCst)), (5, 2));
        assert_eq!(
            res,
            vec![vec![0.0], vec![0.0], vec![0.0], vec![1.0], vec![1.0]]
        );
    }

    #[tokio::test]
    async fn default_max_batch_size_openai_is_2048() {
        assert_eq!(default_max_batch_size(&AiProvider::OpenAi), 2048);
    }

    #[tokio::test]
    async fn default_max_batch_size_ollama_is_256() {
        assert_eq!(default_max_batch_size(&AiProvider::Ollama), 256);
    }

    #[tokio::test]
    async fn dedup_cache_never_reuses_vectors_across_connections_or_models() {
        let (client, counter) = mock_client(2);
        let client = client.with_dedup_cache(Arc::new(EmbeddingDedupCache::new(
            32,
            Duration::from_secs(60),
        )));
        let conns = [
            (
                AiProvider::OpenAi,
                "model-a",
                "key-a",
                "https://a.example/v1",
            ),
            (
                AiProvider::OpenAi,
                "model-b",
                "key-a",
                "https://a.example/v1",
            ),
            (
                AiProvider::OpenAi,
                "model-a",
                "key-b",
                "https://a.example/v1",
            ),
            (
                AiProvider::OpenAi,
                "model-a",
                "key-a",
                "https://b.example/v1",
            ),
            (
                AiProvider::RedRouter,
                "model-a",
                "key-a",
                "https://a.example/v1",
            ),
        ];
        for (i, (prov, model, key, ep)) in conns.iter().enumerate() {
            for _ in 0..2 {
                client
                    .embed_batch_at(prov, model, key, ep, vec!["same text".into()])
                    .await
                    .expect("embed");
                assert_eq!(counter.load(Ordering::SeqCst), i + 1);
            }
        }
    }

    #[tokio::test]
    async fn dedup_on_1000_inputs_10_unique_sends_10_to_provider() {
        let (base, counter) = mock_client(4);
        let cache = Arc::new(EmbeddingDedupCache::new(1024, Duration::from_secs(60)));
        let client = base.with_dedup_cache(Arc::clone(&cache));
        let unique: Vec<_> = (0..10).map(|i| format!("unique text {i}")).collect();
        let texts: Vec<_> = (0..1000).map(|i| unique[i % 10].clone()).collect();
        assert_eq!(
            client
                .embed_batch(&AiProvider::OpenAi, "model", "key", texts.clone())
                .await
                .unwrap()
                .len(),
            1000
        );
        assert_eq!(
            (counter.load(Ordering::SeqCst), cache.misses(), cache.hits()),
            (1, 1000, 0)
        );
        assert_eq!(
            client
                .embed_batch(&AiProvider::OpenAi, "model", "key", texts)
                .await
                .unwrap()
                .len(),
            1000
        );
        assert_eq!((counter.load(Ordering::SeqCst), cache.hits()), (1, 1000));
    }

    #[tokio::test]
    async fn dedup_off_by_default_all_texts_sent() {
        let (client, counter) = mock_client(4);
        let texts: Vec<_> = (0..10).map(|i| format!("text {i}")).collect();
        assert_eq!(
            client
                .embed_batch(&AiProvider::OpenAi, "model", "key", texts.clone())
                .await
                .unwrap()
                .len(),
            10
        );
        let _ = client
            .embed_batch(&AiProvider::OpenAi, "model", "key", texts)
            .await
            .unwrap();
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn chunker_long_text_truncated_to_first_chunk_single_mode() {
        let (base, counter) = mock_client(2);
        let res = base
            .with_max_tokens(10)
            .embed_batch(&AiProvider::OpenAi, "model", "key", vec!["a".repeat(200)])
            .await
            .unwrap();
        assert_eq!((res.len(), counter.load(Ordering::SeqCst)), (1, 1));
    }
}
