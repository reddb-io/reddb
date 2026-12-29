use super::*;
use std::sync::Arc;

use crate::application::entity_payload::{json_string_array_field, parse_kv_value};
use crate::application::patch_payload::{check_patch_of_a_key, lifetime_of_a_key, new_document};
use crate::application::RuntimeEntityPortCtx;
use crate::runtime::write_gate::WriteKind;
use crate::server::header_escape_guard::HeaderEscapeGuard;

impl RedDBServer {
    /// These HTTP endpoints read local storage directly, bypassing SQL routing.
    /// Discard hits and misses if a range install overlaps the read, even if
    /// it finishes in that interval. Keep authorization and validation errors.
    pub(super) fn local_collection_read(
        &self,
        collection: &str,
        read: impl FnOnce() -> HttpResponse,
    ) -> HttpResponse {
        let Some(coord) = self.runtime.cluster_coordinator() else {
            return read();
        };
        let generation = coord.collection_read_generation(collection);
        let response = read();
        if matches!(response.status, 200 | 404)
            && (generation.pending || generation != coord.collection_read_generation(collection))
        {
            return json_error(503, "local replica is recovering, retry the read");
        }
        response
    }

    pub(crate) fn handle_scan(
        &self,
        collection: &str,
        query: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let offset = query
            .get("offset")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let limit = query
            .get("limit")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(100)
            .max(1)
            .min(self.options.max_scan_limit);

        let collection = collection.to_string();
        crate::server::transport::run_use_case(
            move || {
                self.runtime.scan_collection(
                    &collection,
                    Some(crate::runtime::ScanCursor { offset }),
                    limit,
                )
            },
            crate::presentation::entity_json::scan_page_json,
        )
    }

    pub(crate) fn handle_create_row(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::entity_payload::parse_client_row_input(
            collection.to_string(),
            &payload,
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        let ctx = match self.build_write_context(WriteKind::Dml, None, None) {
            Ok(ctx) => ctx,
            Err(err) => return json_error(403, err.to_string()),
        };
        crate::server::transport::run_use_case(
            move || {
                self.runtime.check_direct_write()?;
                self.runtime.create_row_ctx(&ctx, input)
            },
            crate::presentation::entity_json::created_entity_output_json,
        )
    }

    pub(crate) fn handle_create_node(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::entity_payload::parse_create_node_input(
            collection.to_string(),
            &payload,
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        let ctx = match self.build_write_context(WriteKind::Dml, None, None) {
            Ok(ctx) => ctx,
            Err(err) => return json_error(403, err.to_string()),
        };
        crate::server::transport::run_use_case(
            move || {
                self.runtime.check_direct_write()?;
                self.runtime.create_node_ctx(&ctx, input)
            },
            crate::presentation::entity_json::created_entity_output_json,
        )
    }

    pub(crate) fn handle_create_edge(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::entity_payload::parse_create_edge_input(
            collection.to_string(),
            &payload,
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        match self.entity_use_cases().create_edge(input) {
            Ok(output) => json_response(
                200,
                crate::presentation::entity_json::created_entity_output_json(&output),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_bulk_create(
        &self,
        collection: &str,
        body: Vec<u8>,
        handler: fn(&Self, &str, Vec<u8>) -> HttpResponse,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let Some(items) = payload.get("items").and_then(JsonValue::as_array) else {
            return json_error(400, "JSON body must contain an array field named 'items'");
        };
        if items.is_empty() {
            return json_error(400, "field 'items' cannot be empty");
        }

        let create = |(index, item): (usize, &JsonValue)| {
            let item_body = json_to_vec(item).map_err(|err| {
                json_error(
                    400,
                    format!("failed to encode bulk item at index {index}: {err}"),
                )
            })?;
            let response = handler(self, collection, item_body);
            if response.status >= 400 {
                let message = String::from_utf8_lossy(&response.body);
                return Err(json_error(
                    response.status,
                    format!("bulk item {index} failed: {message}"),
                ));
            }
            Ok::<_, HttpResponse>(
                std::str::from_utf8(&response.body)
                    .ok()
                    .and_then(|text| parse_json(text).ok())
                    .map_or(JsonValue::Null, JsonValue::from),
            )
        };
        let created = self.runtime.store_whole_entity_list(items.len(), || {
            items.iter().enumerate().map(create).collect()
        });
        let results: Vec<JsonValue> = match created {
            Ok(Ok(results)) => results,
            Ok(Err(response)) => return response,
            Err(err) => {
                let (status, msg) = crate::server::transport::map_runtime_error(&err);
                return json_error(status, msg);
            }
        };

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("count".to_string(), JsonValue::Number(results.len() as f64));
        object.insert("items".to_string(), JsonValue::Array(results));
        json_response(200, JsonValue::Object(object))
    }

    /// Fast bulk insert for rows through the canonical runtime batch path.
    /// When the body contains `auto_embed`, embeddings are generated in a single
    /// provider round-trip before any rows are inserted (so a provider failure
    /// leaves the collection untouched).
    pub(crate) fn handle_bulk_create_rows_fast(
        &self,
        collection: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        // The client libraries send `rows` and need the IDs of the new rows.
        let (name, wants_ids) = match payload.get("items") {
            Some(_) => ("items", false),
            None if payload.get("rows").is_some() => ("rows", true),
            None => ("items", false),
        };
        let Some(items) = payload.get(name).and_then(JsonValue::as_array) else {
            return json_error(
                400,
                format!("JSON body must contain an array field named '{name}'"),
            );
        };
        if items.is_empty() {
            return json_error(400, format!("field '{name}' cannot be empty"));
        }

        let mut rows = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            match crate::application::entity_payload::parse_client_row_input(
                collection.to_string(),
                item,
            ) {
                Ok(input) => rows.push(input),
                Err(err) => {
                    return json_error(400, format!("bulk item {index} failed: {err}"));
                }
            }
        }

        if let Some(auto_embed) = payload.get("auto_embed") {
            return self.handle_bulk_rows_with_embed(collection, rows, auto_embed);
        }

        let count = rows.len();
        let created = match self.entity_use_cases().create_rows_batch(
            crate::application::CreateRowsBatchInput {
                collection: collection.to_string(),
                rows,
                suppress_events: false,
            },
        ) {
            Ok(created) => created,
            Err(err) => return json_error(400, err.to_string()),
        };

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("count".to_string(), JsonValue::Number(count as f64));
        if wants_ids {
            let ids: Vec<_> = created
                .iter()
                .map(|row| crate::query_payload_render::exact_u64_to_json(row.id.raw()))
                .collect();
            object.insert("affected".to_string(), JsonValue::Number(count as f64));
            object.insert("ids".to_string(), JsonValue::Array(ids.clone()));
            object.insert("rids".to_string(), JsonValue::Array(ids));
        }
        json_response(200, JsonValue::Object(object))
    }

    /// Bulk insert with AUTO EMBED: embed all rows in one provider batch call,
    /// then insert rows. Provider failure aborts before any row is written.
    fn handle_bulk_rows_with_embed(
        &self,
        collection: &str,
        rows: Vec<crate::application::CreateRowInput>,
        auto_embed_json: &JsonValue,
    ) -> HttpResponse {
        let provider_str = match auto_embed_json.get("provider").and_then(JsonValue::as_str) {
            Some(p) => p,
            None => return json_error(400, "auto_embed.provider is required"),
        };
        let fields: Vec<String> = match auto_embed_json.get("fields").and_then(JsonValue::as_array)
        {
            Some(arr) => arr
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
            None => return json_error(400, "auto_embed.fields is required"),
        };
        if fields.is_empty() {
            return json_error(400, "auto_embed.fields cannot be empty");
        }

        let provider = match crate::ai::parse_provider(provider_str) {
            Ok(p) => p,
            Err(e) => return json_error(400, e.to_string()),
        };
        if matches!(provider, crate::ai::AiProvider::Local) {
            let err = crate::ai::local_embeddings_unavailable_error();
            let (status, msg) = crate::server::transport::map_runtime_error(&err);
            return json_error(status, msg);
        }
        if let Err(err) = crate::ai::ensure_provider_supports_embeddings(&provider) {
            return json_error(400, err.to_string());
        }
        let model = crate::ai::resolve_embeddings_model_from_runtime(
            &self.runtime,
            &provider,
            auto_embed_json.get("model").and_then(JsonValue::as_str),
        );
        let crate::ai::AiConnection { api_key, api_base } =
            match crate::ai::resolve_connection_from_runtime(&provider, None, &self.runtime) {
                Ok(k) => k,
                Err(e) => return json_error(400, e.to_string()),
            };

        // Collect one text per row by joining the requested fields.
        let texts: Vec<String> = rows
            .iter()
            .map(|row| {
                let parts: Vec<String> = fields
                    .iter()
                    .filter_map(|field| {
                        row.fields
                            .iter()
                            .find(|(k, _)| k == field)
                            .and_then(|(_, v)| match v {
                                Value::Text(t) if !t.is_empty() => Some(t.to_string()),
                                _ => None,
                            })
                    })
                    .collect();
                parts.join(" ")
            })
            .collect();

        // Embed BEFORE insert so a provider failure leaves the collection untouched.
        let batch_client =
            crate::runtime::ai::batch_client::AiBatchClient::from_runtime(&self.runtime);
        let embeddings = match tokio::runtime::Handle::try_current() {
            Ok(handle) => tokio::task::block_in_place(|| {
                handle.block_on(batch_client.embed_batch_at(
                    &provider,
                    &model,
                    &api_key,
                    &api_base,
                    texts.clone(),
                ))
            }),
            Err(_) => return json_error(500, "AUTO EMBED requires a Tokio runtime context"),
        };
        let embeddings = match embeddings {
            Ok(e) => e,
            Err(e) => return json_error(502, format!("embedding provider error: {e}")),
        };

        let count = rows.len();
        if let Err(err) =
            self.entity_use_cases()
                .create_rows_batch(crate::application::CreateRowsBatchInput {
                    collection: collection.to_string(),
                    rows,
                    suppress_events: false,
                })
        {
            return json_error(400, err.to_string());
        }

        // Store vectors for rows with non-empty embeddings.
        let mut embedded_count = 0usize;
        for (combined, dense) in texts.iter().zip(embeddings) {
            if dense.is_empty() || combined.trim().is_empty() {
                continue;
            }
            if self
                .entity_use_cases()
                .create_vector(crate::application::CreateVectorInput {
                    collection: collection.to_string(),
                    dense,
                    content: Some(combined.clone()),
                    metadata: Vec::new(),
                    link_row: None,
                    link_node: None,
                })
                .is_ok()
            {
                embedded_count += 1;
            }
        }

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("created_count".to_string(), JsonValue::Number(count as f64));
        object.insert(
            "embedded_count".to_string(),
            JsonValue::Number(embedded_count as f64),
        );
        // One batch call regardless of row count — the whole point of this slice.
        object.insert("provider_requests".to_string(), JsonValue::Number(1.0));
        json_response(200, JsonValue::Object(object))
    }

    /// Issue #582 — Analytics slice 4. `POST /collections/:name/batch`.
    /// All-or-nothing commit of a JSON array of rows under a single
    /// Statement frame, with `AnalyticsSchemaRegistry` validation up
    /// front and `Idempotency-Key` replay served from the durable
    /// `red.batch.idempotency` receipts.
    ///
    /// The core ingest pipeline lives in [`process_batch_insert`] so
    /// the RedWire (#587) and gRPC (#585) mirrors can call the same
    /// path and share the dedup cache. This wrapper only does the
    /// HTTP-shaped body parse + response packaging.
    pub(crate) fn handle_batch_insert(
        &self,
        collection: &str,
        body: Vec<u8>,
        idempotency_key: Option<&str>,
    ) -> HttpResponse {
        use crate::runtime::batch_insert::BatchInsertError;

        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let Some(items) = payload.as_array() else {
            return batch_outcome_to_http(BatchOutcome::from_error(
                &BatchInsertError::BodyNotJsonArray,
            ));
        };

        let outcome = process_batch_insert(&self.runtime, collection, items, idempotency_key);
        batch_outcome_to_http(outcome)
    }

    pub(crate) fn handle_create_vector(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::entity_payload::parse_create_vector_input(
            collection.to_string(),
            &payload,
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        match self.entity_use_cases().create_vector(input) {
            Ok(output) => json_response(
                200,
                crate::presentation::entity_json::created_entity_output_json(&output),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_patch_entity(
        &self,
        collection: &str,
        id: u64,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let parsed = match parse_patch_payload(&payload) {
            Ok(parsed) => parsed,
            Err(err) => return patch_error_response(400, &err),
        };

        // Dry-run validates the request (well-formed operations + paths) and
        // never reaches the engine; #751 needs Red UI to surface patch errors
        // before sending a mutation.
        if parsed.dry_run {
            return patch_dry_run_response(parsed.operations.len());
        }

        let operations: Vec<PatchEntityOperation> = parsed
            .operations
            .iter()
            .map(|operation| PatchEntityOperation {
                op: match operation.op {
                    PatchOperationType::Set => PatchEntityOperationType::Set,
                    PatchOperationType::Replace => PatchEntityOperationType::Replace,
                    PatchOperationType::Unset => PatchEntityOperationType::Unset,
                },
                path: operation.path.clone(),
                value: operation.value.clone(),
            })
            .collect();

        match self.entity_use_cases().patch(PatchEntityInput {
            collection: collection.to_string(),
            id: EntityId::new(id),
            payload,
            operations,
        }) {
            Ok(output) => json_response(
                200,
                crate::presentation::entity_json::created_entity_output_json(&output),
            ),
            Err(err @ RedDBError::NotFound(_)) => {
                json_error_code(404, "NOT_FOUND", err.to_string())
            }
            Err(err) => patch_apply_error_response(400, &parsed.operations, err.to_string()),
        }
    }

    pub(crate) fn handle_replace_document(
        &self,
        collection: &str,
        id: u64,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let body_value = match new_document(&payload) {
            Ok((body, _)) => body,
            Err(err) => return json_error(400, err.to_string()),
        };
        // What stands beside `body`: the lifetime and the metadata.
        let mut beside = Map::new();
        if let (Some(object), true) = (payload.as_object(), payload.get("body").is_some()) {
            beside.clone_from(object);
            beside.remove("body");
        }
        let operations = vec![PatchEntityOperation {
            op: PatchEntityOperationType::Replace,
            path: vec!["body".to_string()],
            value: Some(body_value),
        }];

        match self.entity_use_cases().patch(PatchEntityInput {
            collection: collection.to_string(),
            id: EntityId::new(id),
            payload: JsonValue::Object(beside),
            operations,
        }) {
            Ok(output) => json_response(
                200,
                crate::presentation::entity_json::created_entity_output_json(&output),
            ),
            Err(err @ RedDBError::NotFound(_)) => {
                json_error_code(404, "NOT_FOUND", err.to_string())
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }

    /// `PATCH /collections/:name/kvs/:key` — issue #751. Apply structured
    /// JSON Patch operations against a KV value when the stored value is
    /// JSON-compatible (object/array, or a JSON-encoded value). Non-JSON
    /// KV values produce a structured `KV_VALUE_NOT_JSON` error so Red UI
    /// can surface the limitation instead of replacing the value blindly.
    pub(crate) fn handle_patch_kv(
        &self,
        collection: &str,
        key: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let parsed = match parse_patch_payload(&payload) {
            Ok(parsed) => parsed,
            Err(err) => return patch_error_response(400, &err),
        };

        if let Err(err) = check_patch_of_a_key(&payload) {
            return patch_apply_error_response(400, &[], err.to_string());
        }

        let entity_operations: Vec<PatchEntityOperation> = parsed
            .operations
            .iter()
            .map(|operation| PatchEntityOperation {
                op: match operation.op {
                    PatchOperationType::Set => PatchEntityOperationType::Set,
                    PatchOperationType::Replace => PatchEntityOperationType::Replace,
                    PatchOperationType::Unset => PatchEntityOperationType::Unset,
                },
                path: operation.path.clone(),
                value: operation.value.clone(),
            })
            .collect();

        let mut json_value = JsonValue::Null;
        let mut apply = |current: &Value| -> Result<Value, HttpResponse> {
            json_value =
                kv_value_to_json_value(current).map_err(|err| patch_error_response(400, &err))?;
            crate::application::entity::apply_patch_operations_to_json_public(
                &mut json_value,
                &entity_operations,
            )
            .map_err(|message| patch_apply_error_response(400, &parsed.operations, message))?;
            Ok(Value::Json(
                crate::json::to_vec(&json_value).unwrap_or_default(),
            ))
        };
        let changed = if parsed.dry_run {
            self.entity_use_cases()
                .get_kv(collection, key)
                .map(|found| found.map(|(value, id)| apply(&value).map(|_| id)))
        } else {
            let ops = crate::runtime::impl_kv::KvAtomicOps::new(&self.runtime);
            self.runtime
                .check_direct_write()
                .and_then(|()| ops.change(collection, key, apply))
        };
        match changed {
            Ok(None) => {
                let err =
                    PatchValidationError::new("KV_KEY_NOT_FOUND", format!("key not found: {key}"));
                patch_error_response(404, &err)
            }
            Ok(Some(Err(refused))) => refused,
            Ok(Some(Ok(_))) if parsed.dry_run => patch_dry_run_response(parsed.operations.len()),
            Ok(Some(Ok(id))) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "collection".to_string(),
                    JsonValue::String(collection.to_string()),
                );
                object.insert("key".to_string(), JsonValue::String(key.to_string()));
                object.insert("id".to_string(), JsonValue::Number(id.raw() as f64));
                object.insert("value".to_string(), json_value);
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => patch_apply_error_response(400, &parsed.operations, err.to_string()),
        }
    }

    // ── KV endpoints ─────────────────────────────────────────────────

    pub(crate) fn handle_get_kv(&self, collection: &str, key: &str) -> HttpResponse {
        self.local_collection_read(collection, || self.get_kv_response(collection, key))
    }

    fn get_kv_response(&self, collection: &str, key: &str) -> HttpResponse {
        match self.entity_use_cases().get_kv(collection, key) {
            Ok(Some((value, id))) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "collection".to_string(),
                    JsonValue::String(collection.to_string()),
                );
                object.insert("key".to_string(), JsonValue::String(key.to_string()));
                object.insert(
                    "value".to_string(),
                    crate::presentation::entity_json::storage_value_to_json(&value),
                );
                object.insert("id".to_string(), JsonValue::Number(id.raw() as f64));
                json_response(200, JsonValue::Object(object))
            }
            Ok(None) => json_error(404, format!("key not found: {key}")),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_put_kv(&self, collection: &str, key: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let value = match parse_kv_value(&payload) {
            Ok(value) => value,
            Err(err) => return json_error(400, err.to_string()),
        };
        let tags = match json_string_array_field(&payload, "tags") {
            Ok(tags) => tags,
            Err(message) => return json_error(400, message),
        };
        let ttl_ms = match lifetime_of_a_key(&payload, &["value", "tags"]) {
            Ok(ttl_ms) => ttl_ms,
            Err(err) => return json_error(400, err.to_string()),
        };

        let ops = crate::runtime::impl_kv::KvAtomicOps::new(&self.runtime);
        match self
            .runtime
            .check_direct_write()
            .and_then(|()| ops.set_with_tags(collection, key, value, ttl_ms, &tags, false))
        {
            Ok((created, id)) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert("id".to_string(), JsonValue::Number(id.raw() as f64));
                object.insert("created".to_string(), JsonValue::Bool(created));
                object.insert(
                    "tags".to_string(),
                    JsonValue::Array(tags.into_iter().map(JsonValue::String).collect()),
                );
                json_response(if created { 201 } else { 200 }, JsonValue::Object(object))
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_invalidate_kv_tags(
        &self,
        collection: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let tags = match json_string_array_field(&payload, "tags") {
            Ok(tags) if !tags.is_empty() => tags,
            Ok(_) => return json_error(400, "field 'tags' must contain at least one string"),
            Err(message) => return json_error(400, message),
        };
        let ops = crate::runtime::impl_kv::KvAtomicOps::new(&self.runtime);
        match self
            .runtime
            .check_direct_write()
            .and_then(|()| ops.invalidate_tags(collection, &tags))
        {
            Ok(count) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert("invalidated".to_string(), JsonValue::Number(count as f64));
                object.insert(
                    "tags".to_string(),
                    JsonValue::Array(tags.into_iter().map(JsonValue::String).collect()),
                );
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_delete_kv(&self, collection: &str, key: &str) -> HttpResponse {
        match self.entity_use_cases().delete_kv(collection, key) {
            Ok(true) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert("deleted".to_string(), JsonValue::Bool(true));
                object.insert("key".to_string(), JsonValue::String(key.to_string()));
                json_response(200, JsonValue::Object(object))
            }
            Ok(false) => json_error(404, format!("key not found: {key}")),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_watch_kv(
        &self,
        collection: &str,
        key: &str,
        query: &BTreeMap<String, String>,
    ) -> HttpResponse {
        self.local_collection_read(collection, || {
            self.watch_kv_response(collection, key, query)
        })
    }

    fn watch_kv_response(
        &self,
        collection: &str,
        key: &str,
        query: &BTreeMap<String, String>,
    ) -> HttpResponse {
        if let Err(err) = crate::runtime::impl_kv::reject_red_config_kv(collection) {
            return json_error(403, err.to_string());
        }
        let since_lsn = match query.get("since_lsn").map(|v| v.parse::<u64>()) {
            None => self.runtime.cdc_current_lsn(),
            Some(Ok(value)) => value,
            Some(Err(_)) => return json_error(400, "since_lsn must be an unsigned 64-bit integer"),
        };
        let limit = query
            .get("limit")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(100)
            .clamp(1, 1000);

        let batch = if let Some(prefix) = key.strip_suffix(".*") {
            self.runtime
                .kv_watch_batch_since_prefix(collection, prefix, since_lsn, limit)
        } else {
            self.runtime
                .kv_watch_batch_since(collection, key, since_lsn, limit)
        };
        let (events, scanned_through) = match batch {
            Ok(batch) => batch,
            Err(err) => {
                let (status, msg) = crate::server::transport::map_runtime_error(&err);
                return json_error(status, msg);
            }
        };

        let mut body = Vec::new();
        for event in events {
            let Ok(encoded) = crate::json::to_string(&event.to_json_value()) else {
                return json_error(500, "failed to encode KV watch event");
            };
            body.extend_from_slice(b"event: kv\ndata: ");
            body.extend_from_slice(encoded.as_bytes());
            body.extend_from_slice(b"\n\n");
        }

        const NEXT_LSN: &str = "X-RedDB-Next-LSN";
        HttpResponse {
            status: 200,
            body: body.into(),
            content_type: "text/event-stream",
            extra_headers: vec![
                (
                    "Cache-Control",
                    HeaderEscapeGuard::header_value("no-store")
                        .expect("static cache-control header is safe"),
                ),
                (
                    NEXT_LSN,
                    HeaderEscapeGuard::header_value(&scanned_through.to_string())
                        .expect("decimal LSN is a valid header value"),
                ),
                (
                    "Access-Control-Expose-Headers",
                    HeaderEscapeGuard::header_value(NEXT_LSN)
                        .expect("cursor header name is a valid header value"),
                ),
            ],
        }
    }

    // ── Document endpoint ───────────────────────────────────────────

    pub(crate) fn handle_create_document(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let (body_value, lifetime) = match new_document(&payload) {
            Ok(document) => document,
            Err(err) => return json_error(400, err.to_string()),
        };
        let mut metadata = match payload.get("metadata").map(parse_tree_metadata).transpose() {
            Ok(metadata) => metadata.unwrap_or_default(),
            Err(err) => return json_error(400, err),
        };
        metadata.extend(lifetime);

        match self
            .entity_use_cases()
            .create_document(CreateDocumentInput {
                collection: collection.to_string(),
                body: body_value,
                metadata,
                node_links: Vec::new(),
                vector_links: Vec::new(),
            }) {
            Ok(output) => json_response(
                200,
                crate::presentation::entity_json::created_entity_output_json(&output),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_get_entity(&self, collection: &str, id: u64) -> HttpResponse {
        match self
            .runtime
            .get_collection_entity(collection, EntityId::new(id))
        {
            Ok(Some(entity)) => {
                json_response(200, crate::presentation::entity_json::entity_json(&entity))
            }
            Ok(None) => json_error(404, format!("entity not found: {id}")),
            Err(err) => json_error(403, err.to_string()),
        }
    }

    pub(crate) fn handle_delete_entity(&self, collection: &str, id: u64) -> HttpResponse {
        match self.entity_use_cases().delete(DeleteEntityInput {
            collection: collection.to_string(),
            id: EntityId::new(id),
        }) {
            Ok(output) if output.deleted => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert("deleted".to_string(), JsonValue::Bool(true));
                object.insert("id".to_string(), JsonValue::Number(id as f64));
                json_response(200, JsonValue::Object(object))
            }
            Ok(_) => json_error(404, format!("entity not found: {id}")),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_create_tree(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let Some(name) = json_string_field(&payload, "name") else {
            return json_error(400, "field 'name' is required");
        };
        let Some(root_payload) = payload.get("root") else {
            return json_error(400, "field 'root' is required");
        };
        let root = match parse_tree_node_input(root_payload, false) {
            Ok(node) => node,
            Err(err) => return json_error(400, err),
        };
        let default_max_children = payload
            .get("default_max_children")
            .or_else(|| payload.get("max_children"))
            .and_then(JsonValue::as_i64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0);
        let Some(default_max_children) = default_max_children else {
            return json_error(
                400,
                "field 'default_max_children' must be a positive integer",
            );
        };
        let input = crate::application::CreateTreeInput {
            collection: collection.to_string(),
            name,
            root,
            default_max_children,
            if_not_exists: json_bool_field(&payload, "if_not_exists").unwrap_or(false),
        };

        match self.tree_use_cases().create_tree(input) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_drop_tree(&self, collection: &str, tree_name: &str) -> HttpResponse {
        match self
            .tree_use_cases()
            .drop_tree(crate::application::DropTreeInput {
                collection: collection.to_string(),
                name: tree_name.to_string(),
                if_exists: false,
            }) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err @ RedDBError::NotFound(_)) => json_error(404, err.to_string()),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_tree_insert_node(
        &self,
        collection: &str,
        tree_name: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let parent_id = payload
            .get("parent_id")
            .and_then(JsonValue::as_i64)
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0);
        let Some(parent_id) = parent_id else {
            return json_error(400, "field 'parent_id' must be a positive integer");
        };
        let node_payload = payload.get("node").unwrap_or(&payload);
        let node = match parse_tree_node_input(node_payload, true) {
            Ok(node) => node,
            Err(err) => return json_error(400, err),
        };
        let position = match parse_tree_position_input(&payload) {
            Ok(position) => position,
            Err(err) => return json_error(400, err),
        };

        match self
            .tree_use_cases()
            .insert_node(crate::application::InsertTreeNodeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                parent_id,
                node,
                position,
            }) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err @ RedDBError::NotFound(_)) => json_error(404, err.to_string()),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_tree_move(
        &self,
        collection: &str,
        tree_name: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let node_id = payload
            .get("node_id")
            .and_then(JsonValue::as_i64)
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0);
        let parent_id = payload
            .get("parent_id")
            .and_then(JsonValue::as_i64)
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0);
        let Some(node_id) = node_id else {
            return json_error(400, "field 'node_id' must be a positive integer");
        };
        let Some(parent_id) = parent_id else {
            return json_error(400, "field 'parent_id' must be a positive integer");
        };
        let position = match parse_tree_position_input(&payload) {
            Ok(position) => position,
            Err(err) => return json_error(400, err),
        };

        match self
            .tree_use_cases()
            .move_node(crate::application::MoveTreeNodeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                node_id,
                parent_id,
                position,
            }) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err @ RedDBError::NotFound(_)) => json_error(404, err.to_string()),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_tree_delete_node(
        &self,
        collection: &str,
        tree_name: &str,
        node_id: u64,
    ) -> HttpResponse {
        match self
            .tree_use_cases()
            .delete_node(crate::application::DeleteTreeNodeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                node_id,
            }) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err @ RedDBError::NotFound(_)) => json_error(404, err.to_string()),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_tree_validate(&self, collection: &str, tree_name: &str) -> HttpResponse {
        match self
            .tree_use_cases()
            .validate(crate::application::ValidateTreeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
            }) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err @ RedDBError::NotFound(_)) => json_error(404, err.to_string()),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_tree_rebalance(
        &self,
        collection: &str,
        tree_name: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        match self
            .tree_use_cases()
            .rebalance(crate::application::RebalanceTreeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                dry_run: json_bool_field(&payload, "dry_run").unwrap_or(false),
            }) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_result_json::runtime_query_json(&result, &None, &None),
            ),
            Err(err @ RedDBError::NotFound(_)) => json_error(404, err.to_string()),
            Err(err) => json_error(400, err.to_string()),
        }
    }
}

/// Transport-agnostic outcome of a batch insert: the HTTP-shaped status
/// and body, ready to be served verbatim either as an HTTP response or
/// as the payload of a RedWire `BulkOk` / `Error` frame. The body is
/// always a compact JSON object so a downstream consumer can decode it
/// once and present whichever fields the client cares about.
///
/// Sharing this representation across transports lets the durable
/// `(collection, key)` receipt replay byte-for-byte across HTTP, gRPC,
/// and RedWire.
#[derive(Debug, Clone)]
pub(crate) struct BatchOutcome {
    pub status: u16,
    pub body: Vec<u8>,
}

impl BatchOutcome {
    fn ok(count: usize) -> Self {
        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("count".to_string(), JsonValue::Number(count as f64));
        Self {
            status: 200,
            body: JsonValue::Object(object).to_string_compact().into_bytes(),
        }
    }

    pub(crate) fn from_error(err: &crate::runtime::batch_insert::BatchInsertError) -> Self {
        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(false));
        object.insert(
            "code".to_string(),
            JsonValue::String(err.code().to_string()),
        );
        let message = err.message();
        object.insert(
            "error".to_string(),
            crate::json_field::SerializedJsonField::tainted(&message),
        );
        object.insert(
            "message".to_string(),
            crate::json_field::SerializedJsonField::tainted(&message),
        );
        if let Some(index) = err.row_index() {
            object.insert("row_index".to_string(), JsonValue::Number(index as f64));
        }
        Self {
            status: err.http_status(),
            body: JsonValue::Object(object).to_string_compact().into_bytes(),
        }
    }

    fn from_runtime_error(err: &crate::api::RedDBError) -> Self {
        // Non-typed failures (storage write rejection, etc.) keep the
        // existing 400-shape envelope so the HTTP test that asserts
        // `json_error` body shape ({"ok":false,"error":...}) still
        // passes without changes.
        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(false));
        let message = err.to_string();
        object.insert(
            "error".to_string(),
            crate::json_field::SerializedJsonField::tainted(&message),
        );
        Self {
            status: 400,
            body: JsonValue::Object(object).to_string_compact().into_bytes(),
        }
    }
}

fn batch_outcome_to_http(outcome: BatchOutcome) -> HttpResponse {
    HttpResponse {
        status: outcome.status,
        body: outcome.body.into(),
        content_type: "application/json",
        extra_headers: Vec::new(),
    }
}

/// Shared analytics batch-insert pipeline. Mirrored on every transport
/// (HTTP slice 4, gRPC slice 5, RedWire slice 6) so the validation
/// contract, the dedup window, and the all-or-nothing commit all agree.
///
/// Reads:
/// - Durable receipts in `red.batch.idempotency`.
/// - `RED_BATCH_MAX_ROWS` and `RED_BATCH_IDEMPOTENCY_WINDOW_SECS` via
///   `BatchInsertConfig::from_env()`.
/// - The `AnalyticsSchemaRegistry` for any row carrying a registered
///   `event_name`.
///
/// Writes (only on full validation success):
/// - The batch via `EntityUseCases::create_rows_batch`, which already
///   threads CDC through `MutationEngine::commit_rows` so events fire
///   for every row in caller order.
/// - The successful response receipt in the same transaction as the rows,
///   so a retry after response loss replays the exact same body bytes.
pub(crate) fn process_batch_insert(
    runtime: &crate::runtime::RedDBRuntime,
    collection: &str,
    items: &[JsonValue],
    idempotency_key: Option<&str>,
) -> BatchOutcome {
    use crate::runtime::batch_insert::{
        lock_durable_commit, lookup_durable_receipt, unix_time_ms, BatchInsertConfig,
        BatchInsertError,
    };

    let config = BatchInsertConfig::from_env();
    let now_ms = unix_time_ms();

    // Idempotency replay short-circuits before any work so a misshapen
    // retry of an earlier success still returns the committed success.
    let cache_key = idempotency_key.filter(|k| !k.is_empty());
    if cache_key.is_some()
        && runtime
            .connection_in_transaction(crate::runtime::execution_context::current_connection_id())
    {
        return BatchOutcome::from_runtime_error(&crate::api::RedDBError::InvalidOperation(
            "batch Idempotency-Key is autocommit-only".to_string(),
        ));
    }
    if let Some(key) = cache_key {
        match lookup_durable_receipt(runtime, collection, key, now_ms) {
            Ok(Some(receipt)) => {
                return BatchOutcome {
                    status: receipt.status,
                    body: receipt.body,
                }
            }
            Ok(None) => {}
            Err(error) => return BatchOutcome::from_runtime_error(&error),
        }
    }

    if items.len() > config.max_rows {
        return BatchOutcome::from_error(&BatchInsertError::BatchTooLarge {
            limit: config.max_rows,
            got: items.len(),
        });
    }

    // Two-phase: parse + schema-validate every row BEFORE any storage
    // write. All-or-nothing requires that row K's failure leave the
    // collection untouched, so we refuse to start the commit until
    // every row clears the gate.
    let mut row_inputs = Vec::with_capacity(items.len());
    let store = runtime.db().store();
    for (index, item) in items.iter().enumerate() {
        let input = match crate::application::entity_payload::parse_create_row_input(
            collection.to_string(),
            item,
        ) {
            Ok(input) => input,
            Err(err) => {
                return BatchOutcome::from_error(&BatchInsertError::RowParseFailure {
                    index,
                    reason: err.to_string(),
                });
            }
        };

        if let Some(reason) = schema_validate_row(store.as_ref(), &input) {
            return BatchOutcome::from_error(&BatchInsertError::RowSchemaRejected {
                index,
                reason,
            });
        }

        row_inputs.push(input);
    }

    let count = row_inputs.len();
    if let Some(key) = cache_key {
        // Validation can overlap across unrelated requests. Serialize only the
        // durable check+commit window, then re-check because another request
        // with this key may have committed while this one was validating.
        let _commit = lock_durable_commit(collection, key);
        match lookup_durable_receipt(runtime, collection, key, unix_time_ms()) {
            Ok(Some(receipt)) => {
                return BatchOutcome {
                    status: receipt.status,
                    body: receipt.body,
                }
            }
            Ok(None) => {}
            Err(error) => return BatchOutcome::from_runtime_error(&error),
        }

        let outcome = BatchOutcome::ok(count);
        let window_ms = u64::try_from(config.idempotency_window.as_millis()).unwrap_or(u64::MAX);
        let expires_at_ms = unix_time_ms().saturating_add(window_ms);
        let result = commit_batch_with_durable_receipt(
            runtime,
            collection,
            row_inputs,
            key,
            &outcome,
            expires_at_ms,
        );
        return match result {
            Ok(()) => outcome,
            Err(error) => {
                // COMMIT can report a post-durability publication failure. If
                // the receipt is visible, the rows and receipt committed in
                // the same WAL batch and replaying success is authoritative.
                match lookup_durable_receipt(runtime, collection, key, unix_time_ms()) {
                    Ok(Some(receipt)) => BatchOutcome {
                        status: receipt.status,
                        body: receipt.body,
                    },
                    _ => BatchOutcome::from_runtime_error(&error),
                }
            }
        };
    }

    let result = crate::application::EntityUseCases::new(runtime).create_rows_batch(
        crate::application::CreateRowsBatchInput {
            collection: collection.to_string(),
            rows: row_inputs,
            suppress_events: false,
        },
    );

    match result {
        Ok(_) => BatchOutcome::ok(count),
        Err(err) => BatchOutcome::from_runtime_error(&err),
    }
}

fn commit_batch_with_durable_receipt(
    runtime: &crate::runtime::RedDBRuntime,
    collection: &str,
    rows: Vec<crate::application::CreateRowInput>,
    idempotency_key: &str,
    outcome: &BatchOutcome,
    expires_at_ms: u64,
) -> crate::api::RedDBResult<()> {
    let transaction = crate::runtime::batch_insert::BatchTransaction::begin(runtime)?;
    runtime.with_deferred_store_wal_if_transaction(|| {
        crate::application::EntityUseCases::new(runtime).create_rows_batch(
            crate::application::CreateRowsBatchInput {
                collection: collection.to_string(),
                rows,
                suppress_events: false,
            },
        )?;
        crate::runtime::batch_insert::insert_durable_receipt(
            runtime,
            collection,
            idempotency_key,
            outcome.status,
            &outcome.body,
            expires_at_ms,
        )
    })?;
    transaction.commit().map(|_| ())
}

/// Run `AnalyticsSchemaRegistry::validate` against a single row's
/// `payload` when its `event_name` field names a registered schema.
/// Returns `None` when the row passes (or no schema is registered)
/// and `Some(reason)` when the registry rejects.
fn schema_validate_row(
    store: &crate::storage::unified::UnifiedStore,
    input: &crate::application::CreateRowInput,
) -> Option<String> {
    let event_name = input.fields.iter().find_map(|(k, v)| {
        if k.eq_ignore_ascii_case("event_name") {
            match v {
                Value::Text(t) => Some(t.to_string()),
                _ => None,
            }
        } else {
            None
        }
    })?;
    crate::runtime::analytics_schema_registry::latest(store, &event_name)?;
    let payload_json = input
        .fields
        .iter()
        .find_map(|(k, v)| {
            if k.eq_ignore_ascii_case("payload") {
                match v {
                    Value::Text(t) => Some(t.to_string()),
                    _ => None,
                }
            } else {
                None
            }
        })
        .unwrap_or_else(|| "{}".to_string());
    match crate::runtime::analytics_schema_registry::validate(store, &event_name, &payload_json) {
        Ok(()) => None,
        Err(err) => {
            let mapped = crate::runtime::analytics_schema_registry::validation_error_to_reddb(err);
            Some(mapped.to_string())
        }
    }
}

fn parse_tree_node_input(
    payload: &JsonValue,
    allow_max_children: bool,
) -> Result<crate::application::TreeNodeInput, String> {
    let JsonValue::Object(object) = payload else {
        return Err("tree node payload must be a JSON object".to_string());
    };
    let label = object
        .get("label")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .ok_or_else(|| "field 'label' is required".to_string())?;
    let node_type = object
        .get("node_type")
        .or_else(|| object.get("type"))
        .and_then(JsonValue::as_str)
        .map(str::to_string);

    let properties = object
        .get("properties")
        .map(parse_tree_properties)
        .transpose()?
        .unwrap_or_default();
    let metadata = object
        .get("metadata")
        .map(parse_tree_metadata)
        .transpose()?
        .unwrap_or_default();
    let max_children = if allow_max_children {
        object
            .get("max_children")
            .and_then(JsonValue::as_i64)
            .and_then(|value| usize::try_from(value).ok())
    } else {
        None
    };

    Ok(crate::application::TreeNodeInput {
        label,
        node_type,
        properties,
        metadata,
        max_children,
    })
}

fn parse_tree_properties(payload: &JsonValue) -> Result<Vec<(String, Value)>, String> {
    let JsonValue::Object(object) = payload else {
        return Err("field 'properties' must be an object".to_string());
    };
    object
        .iter()
        .map(|(key, value)| {
            crate::application::entity::json_to_storage_value(value)
                .map(|value| (key.clone(), value))
                .map_err(|err| format!("invalid property '{}': {}", key, err))
        })
        .collect()
}

fn parse_tree_metadata(payload: &JsonValue) -> Result<Vec<(String, MetadataValue)>, String> {
    let JsonValue::Object(object) = payload else {
        return Err("field 'metadata' must be an object".to_string());
    };
    object
        .iter()
        .map(|(key, value)| {
            crate::application::entity::json_to_metadata_value(value)
                .map(|value| (key.clone(), value))
                .map_err(|err| format!("invalid metadata '{}': {}", key, err))
        })
        .collect()
}

fn parse_tree_position_input(
    payload: &JsonValue,
) -> Result<crate::application::TreePositionInput, String> {
    match payload.get("position") {
        None | Some(JsonValue::Null) => Ok(crate::application::TreePositionInput::Last),
        Some(JsonValue::String(value)) if value.eq_ignore_ascii_case("first") => {
            Ok(crate::application::TreePositionInput::First)
        }
        Some(JsonValue::String(value)) if value.eq_ignore_ascii_case("last") => {
            Ok(crate::application::TreePositionInput::Last)
        }
        Some(JsonValue::Integer(value)) if *value >= 0 => Ok(
            crate::application::TreePositionInput::Index(*value as usize),
        ),
        Some(JsonValue::Number(value)) if *value >= 0.0 && value.fract().abs() < f64::EPSILON => {
            Ok(crate::application::TreePositionInput::Index(
                *value as usize,
            ))
        }
        Some(_) => Err("field 'position' must be 'first', 'last', or an integer".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};

    fn make_server() -> RedDBServer {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        RedDBServer::new(rt)
    }

    #[test]
    fn kv_watch_cursor_advances_across_filtered_pages() {
        let server = make_server();
        let run = |sql: &str| server.runtime.execute_query(sql).expect(sql);
        run("CREATE KV prices");
        let start = server.runtime.cdc_current_lsn();
        run("KV PUT prices.x = 1");
        run("KV PUT prices.y = 2");
        let middle = server.runtime.cdc_current_lsn();
        let limit = middle - start;
        run("KV PUT prices.fare42 = 95");
        run("KV PUT prices.z = 3");
        let end = server.runtime.cdc_current_lsn();
        assert!(start < middle && middle < end);

        let page = |key: &str, since: Option<u64>| {
            let mut query = BTreeMap::from([("limit".to_string(), limit.to_string())]);
            if let Some(lsn) = since {
                query.insert("since_lsn".to_string(), lsn.to_string());
            }
            let response = server.handle_watch_kv("prices", key, &query);
            assert_eq!(response.status, 200);
            assert_eq!(response.content_type, "text/event-stream");
            let wire = String::from_utf8(response.to_http_bytes()).expect("UTF-8 response");
            let (head, body) = wire.split_once("\r\n\r\n").expect("HTTP headers");
            assert!(head.contains("Cache-Control: no-store"));
            assert!(head.contains("Access-Control-Expose-Headers: X-RedDB-Next-LSN"));
            let cursor = head
                .lines()
                .find_map(|line| line.strip_prefix("X-RedDB-Next-LSN: "))
                .expect("cursor")
                .parse::<u64>()
                .expect("decimal LSN");
            (cursor, body.to_owned())
        };
        for key in ["fare42", "fare.*"] {
            assert_eq!(page(key, None), (end, String::new()));
            for invalid in ["-1", "18446744073709551616", ""] {
                let query = BTreeMap::from([("since_lsn".to_owned(), invalid.to_owned())]);
                assert_eq!(server.handle_watch_kv("prices", key, &query).status, 400);
            }
            let (cursor, body) = page(key, Some(start));
            assert_eq!(cursor, middle);
            assert!(body.is_empty());
            let (cursor, body) = page(key, Some(cursor));
            assert_eq!(cursor, end);
            assert_eq!(body.matches("event: kv\n").count(), 1);
            assert!(body.contains(r#""key":"fare42""#));
            assert_eq!(page(key, Some(cursor)), (end, String::new()));
        }
    }

    #[test]
    fn kv_watch_encoding_failure_discards_the_page_and_cursor() {
        let server = make_server();
        let runtime = &server.runtime;
        runtime
            .execute_query("CREATE KV prices")
            .expect("create KV");
        let since = runtime.cdc_current_lsn();
        runtime
            .execute_query("KV PUT prices.fare42 = 95")
            .expect("put");
        runtime.cdc_emit_kv(
            crate::replication::cdc::ChangeOperation::Update,
            "prices",
            "fare42",
            1,
            Some(JsonValue::Number(95.0)),
            Some(JsonValue::Number(f64::NAN)),
        );
        let query = BTreeMap::from([("since_lsn".to_string(), since.to_string())]);
        for key in ["fare42", "fare.*"] {
            let response = server.handle_watch_kv("prices", key, &query);
            assert_eq!(response.status, 500);
            assert_eq!(response.content_type, "application/json");
            let wire = String::from_utf8(response.to_http_bytes()).expect("UTF-8 response");
            assert!(wire.contains("failed to encode KV watch event"));
            assert!(!wire.contains("event: kv"));
            assert!(!wire.contains("X-RedDB-Next-LSN"));
        }
    }

    #[test]
    fn kv_watch_decodes_the_prefix_marker_once() {
        let server = make_server();
        for sql in ["CREATE KV prices", "KV PUT prices.fare42 = 95"] {
            server.runtime.execute_query(sql).expect(sql);
        }
        for route in ["/collections/prices/kv", "/v1/kv/prices"] {
            for (key, matches) in [("fare.%2A", true), ("fare.%252A", false)] {
                let response = server.route(HttpRequest {
                    method: "GET".to_string(),
                    path: format!("{route}/{key}/watch"),
                    query: BTreeMap::from([("since_lsn".to_string(), "0".to_string())]),
                    headers: BTreeMap::new(),
                    body: Vec::new(),
                });
                assert_eq!(response.status, 200);
                assert_eq!(
                    String::from_utf8_lossy(&response.body).contains(r#""key":"fare42""#),
                    matches,
                    "{route}/{key}"
                );
            }
        }
    }

    fn kv_response(server: &RedDBServer, collection: &str, key: &str) -> JsonValue {
        let response = server.handle_get_kv(collection, key);
        assert_eq!(response.status, 200, "{:?}", response.body);
        crate::json::parse_json(std::str::from_utf8(&response.body).expect("UTF-8 response"))
            .expect("JSON response")
            .into()
    }

    type Create = fn(&RedDBServer, &str, Vec<u8>) -> HttpResponse;

    /// The collection, how it is made, two good items, and one that is refused.
    const LISTS: [(&str, &str, Create, &str, &str); 4] = [
        (
            "people",
            "CREATE GRAPH people",
            RedDBServer::handle_create_node,
            r#"{"label": "A"}, {"label": "B"}"#,
            "{}",
        ),
        (
            "ties",
            "CREATE GRAPH ties",
            RedDBServer::handle_create_edge,
            r#"{"label": "x", "from": 1, "to": 2}, {"label": "x", "from": 2, "to": 1}"#,
            r#"{"label": "x"}"#,
        ),
        (
            "points",
            "CREATE VECTOR points DIM 2 METRIC cosine",
            RedDBServer::handle_create_vector,
            r#"{"dense": [1.0, 0.0]}, {"dense": [0.0, 1.0]}"#,
            r#"{"dense": [1.0, 0.0, 0.0]}"#,
        ),
        (
            "notes",
            "CREATE DOCUMENT notes",
            RedDBServer::handle_create_document,
            r#"{"body": {"a": 1}}, {"body": {"a": 2}}"#,
            r#"{"body": {"a": 3}, "b": 1}"#,
        ),
    ];

    fn bulk(server: &RedDBServer, name: &str, create: Create, items: &str) -> HttpResponse {
        let body = format!(r#"{{"items": [{items}]}}"#).into_bytes();
        server.handle_bulk_create(name, body, create)
    }

    fn how_many(runtime: &RedDBRuntime, name: &str) -> usize {
        let rows = runtime.execute_query(&format!("SELECT * FROM {name}"));
        rows.expect(name).result.records.len()
    }

    /// B-1074: the items before the refused one stayed.
    #[test]
    fn a_list_is_stored_whole_or_not_at_all() {
        let directory = tempfile::tempdir().expect("directory");
        let open = || {
            let path = directory.path().join("lists.rdb");
            RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime")
        };
        let server = RedDBServer::new(open());
        for (name, make, create, good, bad) in LISTS {
            server.runtime.execute_query(make).expect(make);
            let refused = bulk(&server, name, create, &format!("{good}, {bad}"));
            let text = String::from_utf8_lossy(&refused.body);
            assert!(refused.status >= 400, "{name}: {text}");
            assert!(text.contains("bulk item 2 failed"), "{name}: {text}");
            assert_eq!(how_many(&server.runtime, name), 0, "{name}");

            let stored = bulk(&server, name, create, good);
            let text = String::from_utf8_lossy(&stored.body);
            assert_eq!(stored.status, 200, "{name}: {text}");
            assert!(text.contains(r#""count":2"#), "{name}: {text}");
            assert_eq!(how_many(&server.runtime, name), 2, "{name}");

            // A list makes its collection, as one item does.
            let new = format!("new_{name}");
            assert_eq!(bulk(&server, &new, create, good).status, 200, "{new}");
        }
        drop(server);
        let runtime = open();
        for (name, ..) in LISTS {
            assert_eq!(how_many(&runtime, name), 2, "{name} after a restart");
            let new = format!("new_{name}");
            assert_eq!(how_many(&runtime, &new), 2, "{new} after a restart");
        }
    }

    #[test]
    fn a_refused_list_leaves_the_open_transaction_alone() {
        let server = make_server();
        let _request =
            crate::runtime::request_connection::RequestConnection::enter(&server.runtime);
        let run = |sql: &str| server.runtime.execute_query(sql).expect(sql);
        for (name, make, create, good, bad) in LISTS {
            run(make);
            run("BEGIN");
            assert_eq!(bulk(&server, name, create, good).status, 200, "{name}");
            let refused = bulk(&server, name, create, &format!("{good}, {bad}"));
            assert!(refused.status >= 400, "{name}");
            run("COMMIT");
            assert_eq!(how_many(&server.runtime, name), 2, "{name}");
        }
    }

    #[test]
    fn rest_kv_index_preserves_response_and_collection_scope() {
        let server = make_server();
        for (collection, value) in [("first", "one"), ("second", "two")] {
            let body = format!(r#"{{"value":"{value}"}}"#);
            assert_eq!(
                server
                    .handle_put_kv(collection, "app:flag", body.into_bytes())
                    .status,
                201
            );
            let response = kv_response(&server, collection, "app:flag");
            assert_eq!(response.get("ok"), Some(&JsonValue::Bool(true)));
            assert_eq!(
                response.get("collection").and_then(JsonValue::as_str),
                Some(collection)
            );
            assert_eq!(
                response.get("key").and_then(JsonValue::as_str),
                Some("app:flag")
            );
            assert_eq!(
                response.get("value").and_then(JsonValue::as_str),
                Some(value)
            );
            assert!(response.get("id").and_then(JsonValue::as_f64).is_some());
        }
        assert_eq!(server.handle_get_kv("first", "absent").status, 404);
        assert_eq!(server.handle_get_kv("missing", "app:flag").status, 404);
        assert!(server
            .runtime
            .db()
            .store()
            .get_collection("missing")
            .is_none());
        assert_eq!(
            server
                .handle_put_kv("first", "app:flag", br#"{"value":null}"#.to_vec())
                .status,
            200
        );
        assert_eq!(
            kv_response(&server, "first", "app:flag").get("value"),
            Some(&JsonValue::Null)
        );
        assert!(server
            .entity_use_cases()
            .delete_kv("first", "app:flag")
            .expect("delete"));
        assert_eq!(server.handle_get_kv("first", "app:flag").status, 404);
        assert_eq!(
            kv_response(&server, "second", "app:flag")
                .get("value")
                .and_then(JsonValue::as_str),
            Some("two")
        );
    }

    #[test]
    fn rest_kv_index_reads_compact_rows_and_missing_values_after_seal() {
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        let server = make_server();
        let db = server.runtime.db();
        let store = db.store();
        store.create_collection("compact_keys").expect("collection");
        let manager = store.get_collection("compact_keys").expect("manager");
        for (id, key, values, names) in [
            (
                1,
                "present",
                vec![Value::Integer(42)],
                vec!["value".to_string()],
            ),
            (2, "without_value", Vec::new(), Vec::new()),
        ] {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(id), "compact_keys", 1, Vec::new());
            let mut fields = vec![Value::text(key)];
            fields.extend(values);
            let mut field_names = vec!["key".to_string()];
            field_names.extend(names);
            entity.data = EntityData::Row(RowData::with_names(fields, field_names));
            manager.insert(entity).expect("compact keyed row");
        }
        manager.force_seal().expect("seal");
        assert_eq!(
            kv_response(&server, "compact_keys", "present")
                .get("value")
                .and_then(JsonValue::as_f64),
            Some(42.0)
        );
        assert_eq!(
            kv_response(&server, "compact_keys", "without_value").get("value"),
            Some(&JsonValue::Null)
        );
    }

    #[test]
    fn rest_kv_index_retains_read_contract_validation() {
        let server = make_server();
        server
            .runtime
            .execute_query("CREATE TABLE typed (item TEXT)")
            .expect("table");
        let response = server.handle_get_kv("typed", "missing");
        assert_eq!(response.status, 400);
        assert!(String::from_utf8_lossy(&response.body).contains("does not allow 'kv' reads"));

        // Legacy implicit dynamic contracts remain permissive for REST reads.
        server
            .runtime
            .execute_query("KV PUT legacy.'key' = 'value'")
            .expect("seed");
        let db = server.runtime.db();
        let mut contract = db.collection_contract("legacy").expect("implicit contract");
        contract.declared_model = crate::catalog::CollectionModel::Document;
        db.save_collection_contract(contract)
            .expect("legacy contract");
        assert_eq!(
            kv_response(&server, "legacy", "key")
                .get("value")
                .and_then(JsonValue::as_str),
            Some("value")
        );
    }

    #[test]
    fn rest_kv_index_resolves_latest_version_and_tombstone() {
        let server = make_server();
        server
            .runtime
            .execute_query("KV PUT versioned.'key' = 'initial'")
            .expect("seed");
        crate::application::VcsUseCases::new(&server.runtime)
            .set_versioned("versioned", true)
            .expect("versioning");
        server
            .runtime
            .execute_query("KV PUT versioned.'key' = 'latest'")
            .expect("update");
        assert_eq!(
            kv_response(&server, "versioned", "key")
                .get("value")
                .and_then(JsonValue::as_str),
            Some("latest")
        );
        server
            .runtime
            .execute_query("KV DELETE versioned.'key'")
            .expect("tombstone");
        assert_eq!(server.handle_get_kv("versioned", "key").status, 404);
    }

    #[test]
    fn rest_kv_index_applies_snapshot_before_projecting_values() {
        use crate::runtime::execution_context::{CurrentSnapshotGuard, SnapshotContext};
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        use std::collections::HashSet;

        let server = make_server();
        server
            .runtime
            .execute_query("KV PUT snapshots.seed = 0")
            .expect("seed");
        crate::application::VcsUseCases::new(&server.runtime)
            .set_versioned("snapshots", true)
            .expect("versioning");
        let db = server.runtime.db();
        let store = db.store();
        let manager = store.get_collection("snapshots").expect("manager");
        // Allocate real transaction IDs. A snapshot from a different
        // manager cannot describe visibility after the runtime's pooled XIDs.
        let tx = server.runtime.snapshot_manager();
        let initial = tx.begin();
        tx.commit(initial);
        let pending = tx.begin();
        let reader = tx.begin();
        let snapshot = tx.snapshot(reader);
        let replacement = tx.begin();
        tx.commit(replacement);
        for (id, key, value, xmin, xmax) in [
            (1000, "changed", "old", initial, replacement),
            (1001, "deleted", "old", initial, replacement),
            (1002, "changed", "new", replacement, 0),
            (1003, "pending", "uncommitted", pending, 0),
        ] {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(id), "snapshots", id, Vec::new());
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::text(key), Value::text(value)],
                vec!["key".into(), "value".into()],
            ));
            entity.set_xmin(xmin);
            entity.set_xmax(xmax);
            manager.insert(entity).expect("version");
            manager.force_seal().expect("seal version");
        }
        {
            let _snapshot = CurrentSnapshotGuard::install(SnapshotContext {
                branch: None,
                snapshot,
                manager: tx.clone(),
                own_xids: HashSet::new(),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            });
            for key in ["changed", "deleted"] {
                assert_eq!(
                    kv_response(&server, "snapshots", key)
                        .get("value")
                        .and_then(JsonValue::as_str),
                    Some("old")
                );
            }
            assert_eq!(server.handle_get_kv("snapshots", "pending").status, 404);
        }
        tx.commit(reader);
        tx.rollback(pending);
        assert_eq!(
            kv_response(&server, "snapshots", "changed")
                .get("value")
                .and_then(JsonValue::as_str),
            Some("new")
        );
        assert_eq!(server.handle_get_kv("snapshots", "deleted").status, 404);
    }

    /// A refused edge refuses its node, as a refused node does: the items
    /// before it stay, this one and the later ones are not stored.
    #[test]
    fn a_bulk_call_stops_at_a_node_whose_edge_is_refused() {
        let server = make_server();
        for sql in [
            "CREATE GRAPH net",
            "CREATE POLICY nodes ON NODES OF net USING (true)",
            "CREATE POLICY edges ON EDGES OF net USING (false)",
            "ALTER TABLE net ENABLE ROW LEVEL SECURITY",
        ] {
            let body = format!(r#"{{"query": "{sql}"}}"#);
            assert_eq!(server.handle_query(body.into_bytes()).status, 200, "{sql}");
        }
        let body = r#"{"items": [{"label": "a"}, {"label": "b", "links": {"nodes": [{"id": 1}]}}, {"label": "c"}]}"#;
        crate::runtime::mvcc::set_current_auth_identity("clerk".into(), crate::auth::Role::Write);
        let answer = server.handle_bulk_create(
            "net",
            body.as_bytes().to_vec(),
            RedDBServer::handle_create_node,
        );
        crate::runtime::mvcc::clear_current_auth_identity();
        let text = String::from_utf8_lossy(&answer.body);
        assert!(answer.status >= 400, "{text}");
        assert!(text.contains("bulk item 1 failed"), "{text}");
        let store = server.runtime.db().store();
        let stored = store.get_collection("net").expect("graph").count();
        assert_eq!(stored, 1);
    }

    /// One field of a key is changed through `PATCH`.
    fn patch_key(server: &RedDBServer, field: usize, value: usize) -> HttpResponse {
        let body = format!(
            r#"{{"operations": [{{"op": "set", "path": "/f{field}", "value": {value}}}]}}"#
        );
        server.handle_patch_kv("keys", "a", body.into_bytes())
    }

    /// Keys in memory, on disk, and with a history.
    fn servers_with_keys(test: impl Fn(&RedDBServer, &str)) {
        let folder = tempfile::tempdir().expect("folder");
        for (name, options, versioned) in [
            ("in memory", RedDBOptions::in_memory(), false),
            ("with a history", RedDBOptions::in_memory(), true),
            (
                "on disk",
                RedDBOptions::persistent(folder.path().join("data.rdb")),
                false,
            ),
        ] {
            let server = RedDBServer::new(RedDBRuntime::with_options(options).expect("runtime"));
            server
                .runtime
                .execute_query("CREATE KV keys")
                .expect("keys");
            if versioned {
                crate::application::VcsUseCases::new(&server.runtime)
                    .set_versioned("keys", true)
                    .expect("versioning");
            }
            test(&server, name);
        }
    }

    #[test]
    fn a_patch_of_a_key_keeps_its_tags_and_the_end_of_its_lifetime() {
        servers_with_keys(|server, name| {
            server
                .runtime
                .execute_query(
                    r#"KV PUT keys.a = {"f0": 0, "x": 1} EXPIRE 60000 ms TAGS [red, blue]"#,
                )
                .expect("key");
            let kept = || {
                let ops = crate::runtime::impl_kv::KvAtomicOps::new(&server.runtime);
                let mut tags = ops.tags_for_key("keys", "a");
                tags.sort();
                let (_, id) = server
                    .entity_use_cases()
                    .get_kv("keys", "a")
                    .expect("read")
                    .expect("the key");
                let store = server.runtime.db().store();
                let metadata = store.get_metadata("keys", id).expect("metadata");
                let end = metadata.get("_expires_at").cloned();
                (tags, end.expect("a lifetime"))
            };
            let before = kept();
            assert_eq!(before.0, ["blue", "red"], "{name}");
            std::thread::sleep(std::time::Duration::from_millis(5));
            let field = |name: &str| {
                let read = kv_response(server, "keys", "a");
                let read = read.get("value").and_then(|value| value.get(name));
                read.and_then(JsonValue::as_f64)
            };
            for value in 1..=2 {
                let answer = patch_key(server, 0, value);
                assert_eq!(answer.status, 200, "{name}: {:?}", answer.body);
                assert_eq!(kept(), before, "{name}");
                assert_eq!(field("f0"), Some(value as f64), "{name}");
                assert_eq!(field("x"), Some(1.0), "{name}");
            }

            // A patch that is only tried changes nothing.
            let tried = br#"{"dry_run": true,
                "operations": [{"op": "set", "path": "/f0", "value": 9}]}"#;
            let tried = server.handle_patch_kv("keys", "a", tried.to_vec());
            assert_eq!(tried.status, 200, "{name}");
            assert_eq!(kept(), before, "{name}");
            assert_eq!(field("f0"), Some(2.0), "{name}");

            // Nor does one that can't be done: a list has no field.
            let list = "KV PUT keys.b = [1, 2]";
            server.runtime.execute_query(list).expect(list);
            let read = kv_response(server, "keys", "b");
            let change = br#"{"operations": [{"op": "set", "path": "/f0", "value": 9}]}"#;
            let refused = server.handle_patch_kv("keys", "b", change.to_vec());
            assert_eq!(refused.status, 400, "{name}");
            assert_eq!(kv_response(server, "keys", "b"), read, "{name}");
            let missing = server.handle_patch_kv("keys", "none", b"{}".to_vec());
            assert_eq!(missing.status, 404, "{name}");
        });
    }

    #[test]
    fn many_patches_of_one_key_at_once_are_all_there() {
        const CLIENTS: usize = 8;
        servers_with_keys(|server, name| {
            server
                .runtime
                .execute_query(r#"KV PUT keys.a = {"start": 0}"#)
                .expect("key");
            let mut wrong = Vec::new();
            for value in 1..=25 {
                let start = std::sync::Barrier::new(CLIENTS);
                let answers: Vec<u16> = std::thread::scope(|scope| {
                    let clients: Vec<_> = (0..CLIENTS)
                        .map(|field| {
                            let start = &start;
                            scope.spawn(move || {
                                start.wait();
                                patch_key(server, field, value).status
                            })
                        })
                        .collect();
                    clients
                        .into_iter()
                        .map(|client| client.join().expect("client"))
                        .collect()
                });
                if answers.iter().any(|status| *status != 200) {
                    wrong.push(format!("round {value}: answers {answers:?}"));
                }
                let read = kv_response(server, "keys", "a");
                let read = read.get("value").expect("value");
                for field in 0..CLIENTS {
                    let found = read.get(&format!("f{field}")).and_then(JsonValue::as_f64);
                    if found != Some(value as f64) {
                        wrong.push(format!("round {value}: f{field} is {found:?}"));
                    }
                }
            }
            assert!(
                wrong.is_empty(),
                "{name}: {} wrong, {wrong:#?}",
                wrong.len()
            );
        });
    }

    fn post_bulk_rows(server: &RedDBServer, collection: &str, body: &str) -> HttpResponse {
        server.handle_bulk_create_rows_fast(collection, body.as_bytes().to_vec())
    }

    #[test]
    fn bulk_create_rows_legacy_path_unchanged() {
        let server = make_server();
        // CREATE the collection first
        let ddl = r#"{"query": "CREATE TABLE articles (id INTEGER, title TEXT)"}"#;
        let r = server.handle_query(ddl.as_bytes().to_vec());
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));

        let body = r#"{"items": [{"fields": {"id": 1, "title": "hello"}}, {"fields": {"id": 2, "title": "world"}}]}"#;
        let r = post_bulk_rows(&server, "articles", body);
        assert_eq!(r.status, 200);
        let parsed = crate::json::parse_json(std::str::from_utf8(&r.body).unwrap()).unwrap();
        assert_eq!(parsed.get("count").and_then(|v| v.as_f64()), Some(2.0));
        // legacy response has no embedded_count field
        assert!(parsed.get("embedded_count").is_none());
    }

    #[test]
    fn the_bodies_of_the_client_libraries_are_accepted() {
        let server = make_server();
        let read = |sql: &str| {
            let body = format!(r#"{{"query": "{sql}"}}"#);
            let response = server.handle_query(body.into_bytes());
            assert_eq!(response.status, 200);
            String::from_utf8_lossy(&response.body).into_owned()
        };
        read("CREATE TABLE declared (id INTEGER, v TEXT)");
        for table in ["declared", "made_by_insert"] {
            let one = server.handle_create_row(table, br#"{"id": 1, "v": "one"}"#.to_vec());
            assert_eq!(one.status, 200, "{}", String::from_utf8_lossy(&one.body));

            for (first, body) in [
                (2, r#"{"rows": [{"id": 2, "v": "x"}, {"id": 3, "v": "x"}]}"#),
                (
                    4,
                    r#"{"rows": [{"fields": {"id": 4, "v": "x"}}, {"fields": {"id": 5, "v": "x"}}]}"#,
                ),
            ] {
                let many = post_bulk_rows(&server, table, body);
                let text = String::from_utf8_lossy(&many.body).into_owned();
                assert_eq!(many.status, 200, "{text}");
                let parsed = crate::json::parse_json(&text).expect("answer");
                let ids = parsed.get("ids").and_then(|ids| ids.as_array());
                assert_eq!(ids.map(|ids| ids.len()), Some(2), "{text}");
                assert_eq!(parsed.get("affected").and_then(|n| n.as_f64()), Some(2.0));
                assert_eq!(parsed.get("rids"), parsed.get("ids"));
                let found = read(&format!(
                    "SELECT v FROM {table} WHERE id >= {first} AND v = 'x'"
                ));
                assert!(found.contains(r#""v":"x""#), "{found}");
            }
            let count = read(&format!("SELECT COUNT(*) AS n FROM {table}"));
            assert!(count.contains(r#""n":5"#), "{count}");
        }

        let nothing = post_bulk_rows(&server, "declared", r#"{"rows": []}"#);
        assert_eq!(nothing.status, 400);
        let wrong = post_bulk_rows(&server, "declared", r#"{"rows": [{"id": 9, "v": "y"}, 7]}"#);
        assert_eq!(wrong.status, 400);
        assert!(read("SELECT COUNT(*) AS n FROM declared").contains(r#""n":5"#));
    }

    #[test]
    fn bulk_rows_with_embed_missing_provider_returns_400() {
        let server = make_server();
        let ddl = r#"{"query": "CREATE TABLE docs (body TEXT)"}"#;
        server.handle_query(ddl.as_bytes().to_vec());

        let body =
            r#"{"items": [{"fields": {"body": "hello"}}], "auto_embed": {"fields": ["body"]}}"#;
        let r = post_bulk_rows(&server, "docs", body);
        assert_eq!(r.status, 400);
        let text = String::from_utf8_lossy(&r.body);
        assert!(
            text.contains("provider"),
            "expected provider error, got: {text}"
        );
    }

    #[test]
    fn bulk_rows_with_embed_missing_fields_returns_400() {
        let server = make_server();
        let ddl = r#"{"query": "CREATE TABLE docs (body TEXT)"}"#;
        server.handle_query(ddl.as_bytes().to_vec());

        let body =
            r#"{"items": [{"fields": {"body": "hello"}}], "auto_embed": {"provider": "openai"}}"#;
        let r = post_bulk_rows(&server, "docs", body);
        assert_eq!(r.status, 400);
        let text = String::from_utf8_lossy(&r.body);
        assert!(
            text.contains("fields"),
            "expected fields error, got: {text}"
        );
    }

    #[test]
    fn bulk_rows_with_embed_empty_fields_returns_400() {
        let server = make_server();
        let ddl = r#"{"query": "CREATE TABLE docs (body TEXT)"}"#;
        server.handle_query(ddl.as_bytes().to_vec());

        let body = r#"{"items": [{"fields": {"body": "hello"}}], "auto_embed": {"provider": "openai", "fields": []}}"#;
        let r = post_bulk_rows(&server, "docs", body);
        assert_eq!(r.status, 400);
        let text = String::from_utf8_lossy(&r.body);
        assert!(
            text.contains("fields"),
            "expected fields error, got: {text}"
        );
    }

    #[test]
    fn bulk_rows_with_embed_invalid_provider_returns_400() {
        let server = make_server();
        let ddl = r#"{"query": "CREATE TABLE docs (body TEXT)"}"#;
        server.handle_query(ddl.as_bytes().to_vec());

        let body = r#"{"items": [{"fields": {"body": "hello"}}], "auto_embed": {"provider": "not-a-real-provider", "fields": ["body"]}}"#;
        let r = post_bulk_rows(&server, "docs", body);
        assert_eq!(r.status, 400);
    }

    #[test]
    fn bulk_rows_empty_items_returns_400() {
        let server = make_server();
        let r = post_bulk_rows(&server, "any", r#"{"items": []}"#);
        assert_eq!(r.status, 400);
    }

    #[test]
    fn bulk_rows_missing_items_returns_400() {
        let server = make_server();
        let r = post_bulk_rows(&server, "any", r#"{"other": []}"#);
        assert_eq!(r.status, 400);
    }

    // ── Issue #582 — BatchInsertEndpoint ──────────────────────────────

    fn post_batch(
        server: &RedDBServer,
        collection: &str,
        body: &str,
        idempotency_key: Option<&str>,
    ) -> HttpResponse {
        server.handle_batch_insert(collection, body.as_bytes().to_vec(), idempotency_key)
    }

    fn create_table(server: &RedDBServer, ddl: &str) {
        let body = format!(r#"{{"query": "{ddl}"}}"#);
        let r = server.handle_query(body.into_bytes());
        assert_eq!(
            r.status,
            200,
            "ddl failed: {}",
            String::from_utf8_lossy(&r.body)
        );
    }

    #[test]
    fn batch_insert_happy_path_returns_200_with_count() {
        let server = make_server();
        create_table(&server, "CREATE TABLE events (id INTEGER, name TEXT)");

        let body = r#"[
            {"fields": {"id": 1, "name": "a"}},
            {"fields": {"id": 2, "name": "b"}},
            {"fields": {"id": 3, "name": "c"}}
        ]"#;
        let r = post_batch(&server, "events", body, None);
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        let parsed = crate::json::parse_json(std::str::from_utf8(&r.body).unwrap()).unwrap();
        assert_eq!(parsed.get("count").and_then(|v| v.as_f64()), Some(3.0));
    }

    #[test]
    fn batch_insert_oversize_returns_413_before_storage() {
        let server = make_server();
        create_table(&server, "CREATE TABLE events (id INTEGER, name TEXT)");

        // Build a body one row over the documented default ceiling so
        // we don't touch the process-wide env, which other tests in
        // this module read.
        let max = 10_000;
        let mut body = String::from("[");
        for i in 0..(max + 1) {
            if i > 0 {
                body.push(',');
            }
            body.push_str(&format!("{{\"fields\":{{\"id\":{i},\"name\":\"x\"}}}}"));
        }
        body.push(']');
        let r = post_batch(&server, "events", &body, None);
        assert_eq!(r.status, 413, "{}", String::from_utf8_lossy(&r.body));
        let text = String::from_utf8_lossy(&r.body);
        assert!(text.contains("BatchTooLarge"), "body={text}");
        assert!(text.contains("\"code\":\"BatchTooLarge\""), "body={text}");

        // Storage should be untouched — a scan returns zero rows.
        let scan = server.handle_scan("events", &Default::default());
        let scan_text = String::from_utf8_lossy(&scan.body);
        assert!(
            !scan_text.contains("\"id\":1"),
            "oversize batch leaked rows: {scan_text}"
        );
    }

    #[test]
    fn batch_insert_row_failure_rolls_back_whole_batch() {
        let server = make_server();
        create_table(&server, "CREATE TABLE events (id INTEGER, name TEXT)");

        // Row 1 omits the required `fields` object — the row-parse
        // step rejects before any commit fires.
        let body = r#"[
            {"fields": {"id": 1, "name": "a"}},
            {"not_fields": {"id": 2}},
            {"fields": {"id": 3, "name": "c"}}
        ]"#;
        let r = post_batch(&server, "events", body, None);
        assert_eq!(r.status, 400, "{}", String::from_utf8_lossy(&r.body));
        let text = String::from_utf8_lossy(&r.body);
        assert!(text.contains("\"row_index\":1"), "body={text}");
        assert!(text.contains("RowParseFailure"), "body={text}");

        // Storage is untouched (row 0 was never committed even
        // though it would have parsed cleanly on its own).
        let scan = server.handle_scan("events", &Default::default());
        let scan_text = String::from_utf8_lossy(&scan.body);
        assert!(
            !scan_text.contains("\"id\":1"),
            "row 0 leaked despite row 1 rejection: {scan_text}"
        );
    }

    #[test]
    fn batch_insert_idempotency_key_replays_committed_result() {
        let server = make_server();
        create_table(&server, "CREATE TABLE events (id INTEGER, name TEXT)");

        let body = r#"[{"fields": {"id": 1, "name": "first"}}]"#;
        let r1 = post_batch(&server, "events", body, Some("replay-token-1"));
        assert_eq!(r1.status, 200);
        let body1 = String::from_utf8_lossy(&r1.body).to_string();

        // Replay with the same key + DIFFERENT body should still
        // return the committed prior result and NOT execute again.
        let other_body = r#"[{"fields": {"id": 2, "name": "second"}}]"#;
        let r2 = post_batch(&server, "events", other_body, Some("replay-token-1"));
        assert_eq!(r2.status, 200);
        assert_eq!(
            String::from_utf8_lossy(&r2.body).to_string(),
            body1,
            "replay must return the committed body byte-for-byte"
        );

        // Storage holds only the first row, proving the replay did
        // not re-execute.
        let scan = server.handle_scan("events", &Default::default());
        assert_eq!(scan.status, 200);
        let page = crate::json::parse_json(std::str::from_utf8(&scan.body).unwrap()).unwrap();
        assert_eq!(
            page.get("total").and_then(|value| value.as_f64()),
            Some(1.0)
        );
        // Resolve the fields by name for both named and positional storage.
        let stored = server.runtime.scan_collection("events", None, 2).unwrap();
        assert_eq!(stored.items.len(), 1);
        let row = stored.items[0].data.as_row().unwrap();
        assert_eq!(row.get_field("id"), Some(&Value::Integer(1)));
        assert_eq!(row.get_field("name"), Some(&Value::text("first")));
    }

    #[test]
    fn failed_atomic_receipt_commit_leaves_no_rows_or_false_replay() {
        use std::sync::atomic::Ordering;

        let server = make_server();
        create_table(
            &server,
            "CREATE TABLE receipt_failure (id INTEGER, name TEXT)",
        );
        server
            .runtime()
            .db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);

        let body = r#"[{"fields": {"id": 1, "name": "first-attempt"}}]"#;
        let failed = post_batch(
            &server,
            "receipt_failure",
            body,
            Some("atomic-failure-token"),
        );
        assert_eq!(
            failed.status,
            400,
            "{}",
            String::from_utf8_lossy(&failed.body)
        );
        let after_failure = server.handle_scan("receipt_failure", &Default::default());
        assert!(
            !String::from_utf8_lossy(&after_failure.body).contains("first-attempt"),
            "a failed WAL batch exposed its data rows"
        );

        let retry = post_batch(
            &server,
            "receipt_failure",
            body,
            Some("atomic-failure-token"),
        );
        assert_eq!(
            retry.status,
            200,
            "{}",
            String::from_utf8_lossy(&retry.body)
        );
        let after_retry = String::from_utf8_lossy(
            &server
                .handle_scan("receipt_failure", &Default::default())
                .body,
        )
        .into_owned();
        assert!(after_retry.contains("first-attempt"), "{after_retry}");
        assert!(after_retry.contains("\"total\":1"), "{after_retry}");
    }

    #[test]
    fn batch_insert_schema_validation_rejects_unknown_field() {
        use crate::runtime::analytics_schema_registry as reg;

        let server = make_server();
        create_table(
            &server,
            "CREATE TABLE events (event_name TEXT, payload TEXT)",
        );

        // Register a schema that only allows {"url"}.
        let schema =
            r#"{"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}"#;
        reg::register(server.runtime().db().store().as_ref(), "click", schema)
            .expect("register schema");

        // Row 1 carries an unknown `extra` field — registry must
        // reject before any commit.
        let body = r#"[
            {"fields": {"event_name": "click", "payload": "{\"url\":\"/a\"}"}},
            {"fields": {"event_name": "click", "payload": "{\"url\":\"/b\",\"extra\":1}"}}
        ]"#;
        let r = post_batch(&server, "events", body, None);
        assert_eq!(r.status, 400, "{}", String::from_utf8_lossy(&r.body));
        let text = String::from_utf8_lossy(&r.body);
        assert!(text.contains("RowSchemaRejected"), "body={text}");
        assert!(text.contains("\"row_index\":1"), "body={text}");

        // Storage is untouched.
        let scan = server.handle_scan("events", &Default::default());
        let scan_text = String::from_utf8_lossy(&scan.body);
        assert!(
            !scan_text.contains("\"url\":\"/a\""),
            "row 0 leaked despite row 1 schema rejection: {scan_text}"
        );
    }

    fn text(response: &HttpResponse) -> String {
        String::from_utf8_lossy(&response.body).replace(['\\', ' '], "")
    }

    /// A server with the collection `t`, filled by `setup`, and the id of the
    /// first entity in it.
    fn server_with(setup: &[&str]) -> (RedDBServer, u64) {
        let server = make_server();
        for sql in setup {
            server.runtime.execute_query(sql).expect(sql);
        }
        let page = server.runtime.scan_collection("t", None, 10).expect("scan");
        let first = page.items.first().expect("an entity");
        (server, first.logical_id().raw())
    }

    /// Everything in `t`, as a query answers it.
    fn read_all(server: &RedDBServer) -> String {
        let query = br#"{"query": "SELECT * FROM t"}"#;
        text(&server.handle_query(query.to_vec()))
    }

    fn entity(server: &RedDBServer, id: u64) -> crate::storage::UnifiedEntity {
        let read = server.runtime.get_collection_entity("t", EntityId::new(id));
        read.expect("read").expect("the entity")
    }

    /// Whether the entity has a lifetime of its own.
    fn has_lifetime(server: &RedDBServer, id: u64) -> bool {
        let store = server.runtime.db().store();
        let metadata = store
            .get_metadata("t", entity(server, id).id)
            .unwrap_or_default();
        ["_ttl", "_ttl_ms", "_expires_at"]
            .into_iter()
            .filter_map(|name| metadata.get(name))
            .any(|value| !matches!(value, crate::storage::unified::MetadataValue::Null))
    }

    const LIFETIME_FIELDS: &str = r#"{"id": 1, "ttl": 3, "ttl_ms": 4, "expires_at": 5,
        "_ttl": 6, "_ttl_ms": 7, "_expires_at": 8, "note": "a"}"#;

    /// The fields of a document can have the names that set a lifetime.
    #[test]
    fn a_document_comes_back_as_it_was_read() {
        let insert = format!("INSERT INTO t DOCUMENT VALUES ({LIFETIME_FIELDS})");
        for (change, expected) in [
            (LIFETIME_FIELDS, r#""ttl":3"#),
            (&LIFETIME_FIELDS.replace('3', "33"), r#""ttl":33"#),
            (r#"{"note": "b", "ttl": "gold"}"#, r#""ttl":"gold""#),
            (r#"{"body": {"ttl": "gold"}}"#, r#""ttl":"gold""#),
            (r#"{"fields": {"ttl": "gold"}}"#, r#""ttl":"gold""#),
        ] {
            let (server, id) = server_with(&["CREATE DOCUMENT t", &insert]);
            let answer = server.handle_patch_entity("t", id, change.as_bytes().to_vec());
            assert_eq!(answer.status, 200, "{change}: {}", text(&answer));
            assert!(!has_lifetime(&server, id), "{change}");
            let read = read_all(&server);
            for field in [expected, r#""expires_at":5"#, r#""_ttl_ms":7"#] {
                assert!(read.contains(field), "{change}: no {field} in {read}");
            }
        }
    }

    #[test]
    fn a_patch_sets_the_lifetime_of_a_document() {
        let insert = format!("INSERT INTO t DOCUMENT VALUES ({LIFETIME_FIELDS})");
        for (change, kept) in [
            (r#"{"ttl": "30m"}"#, 3),
            (r#"{"fields": {"ttl": 9}, "ttl": "30m"}"#, 9),
            (r#"{"body": {"ttl": 9}, "ttl_ms": 60000}"#, 9),
        ] {
            let (server, id) = server_with(&["CREATE DOCUMENT t", &insert]);
            // The second time, the document has a lifetime already.
            for _ in 0..2 {
                let answer = server.handle_patch_entity("t", id, change.as_bytes().to_vec());
                assert_eq!(answer.status, 200, "{change}: {}", text(&answer));
                assert!(has_lifetime(&server, id), "{change}");
            }
            let read = read_all(&server);
            assert!(
                read.contains(&format!(r#""ttl":{kept}"#)),
                "{change}: {read}"
            );
        }
    }

    #[test]
    fn a_value_that_is_no_lifetime_is_refused_with_the_way_to_store_it() {
        let insert = r#"INSERT INTO t DOCUMENT VALUES ({"id": 1, "note": "a"})"#;
        let (server, id) = server_with(&["CREATE DOCUMENT t", insert]);
        for (change, reason) in [
            (r#"{"note": "b", "ttl": "gold"}"#, "inside'body'"),
            // Beside `operations` there is no place for a field.
            (
                r#"{"operations": [{"op": "set", "path": "/body/note", "value": "c"}], "x": 1}"#,
                "'x'",
            ),
        ] {
            let refused = server.handle_patch_entity("t", id, change.as_bytes().to_vec());
            assert_eq!(refused.status, 400, "{change}");
            assert!(text(&refused).contains(reason), "{}", text(&refused));
            let read = read_all(&server);
            assert!(read.contains(r#""note":"a""#), "{change}: {read}");
        }
        let change = br#"{"body": {"ttl": "gold"}}"#;
        let accepted = server.handle_patch_entity("t", id, change.to_vec());
        assert_eq!(accepted.status, 200, "{}", text(&accepted));
        assert!(read_all(&server).contains(r#""ttl":"gold""#));
        assert!(!has_lifetime(&server, id));
    }

    /// A value that the server would drop is refused, and nothing changes.
    #[test]
    fn a_patch_with_unknown_names_is_refused() {
        for setup in [
            &[
                "CREATE TABLE t (id INT, a INT)",
                "INSERT INTO t (id, a) VALUES (1, 1)",
            ][..],
            &["CREATE KV t", r#"KV PUT t.a = {"a": 1}"#],
            &[
                "CREATE GRAPH t",
                "INSERT INTO t NODE (label, node_type, a) VALUES ('x', 'N', 1)",
            ],
            &["INSERT INTO t VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')"],
        ] {
            let (server, id) = server_with(setup);
            let before = entity(&server, id).data;
            let patch = |change: &str| {
                let answer = server.handle_patch_entity("t", id, change.as_bytes().to_vec());
                (answer.status, text(&answer))
            };
            let (status, message) = patch(r#"{"a": 2, "b": 3}"#);
            assert_eq!(status, 400, "{setup:?}: {message}");
            assert!(message.contains("'a','b'"), "{setup:?}: {message}");
            assert!(message.contains("'fields'"), "{setup:?}: {message}");
            assert!(!message.contains("wholeanswer"), "{setup:?}: {message}");
            let (status, message) = patch(r#"{"rid": 1, "a": 2, "ttl": "30m"}"#);
            assert_eq!(status, 400, "{setup:?}: {message}");
            assert!(message.contains("wholeanswer"), "{setup:?}: {message}");
            assert!(entity(&server, id).data == before, "{setup:?}");
            assert!(!has_lifetime(&server, id), "{setup:?}");

            let (status, message) = patch(r#"{"ttl": "30m"}"#);
            assert_eq!(status, 200, "{setup:?}: {message}");
            assert!(has_lifetime(&server, id), "{setup:?}");
        }
    }

    #[test]
    fn a_patch_of_an_edge_with_unknown_names_is_refused() {
        let (server, _) = server_with(&[
            "CREATE GRAPH t",
            "INSERT INTO t NODE (label, node_type) VALUES ('x', 'N')",
            "INSERT INTO t NODE (label, node_type) VALUES ('y', 'N')",
            "INSERT INTO t EDGE (from, to, label, a) VALUES ('x', 'y', 'E', 1)",
        ]);
        let page = server.runtime.scan_collection("t", None, 10).expect("scan");
        let edge = page
            .items
            .iter()
            .find(|item| matches!(item.data, crate::storage::EntityData::Edge(_)))
            .expect("the edge");
        let id = edge.logical_id().raw();
        let refused = server.handle_patch_entity("t", id, br#"{"a": 2}"#.to_vec());
        assert_eq!(refused.status, 400);
        assert!(text(&refused).contains("'a'"), "{}", text(&refused));
        let accepted = server.handle_patch_entity("t", id, br#"{"fields": {"a": 2}}"#.to_vec());
        assert_eq!(accepted.status, 200, "{}", text(&accepted));
    }

    /// The names beside `body` set the lifetime of a document, or are refused.
    #[test]
    fn a_new_document_gets_the_lifetime_that_stands_beside_it() {
        let server = make_server();
        let create = "CREATE DOCUMENT t";
        server.runtime.execute_query(create).expect(create);
        let post = |body: &str| server.handle_create_document("t", body.as_bytes().to_vec());
        for refused in [
            r#"{"body": {"id": 1}, "title": "x"}"#,
            r#"{"body": {"id": 1}, "ttl": "gold"}"#,
        ] {
            let answer = post(refused);
            assert_eq!(answer.status, 400, "{refused}: {}", text(&answer));
        }
        assert_eq!(post(r#"{"body": {"id": 1}, "ttl": "30m"}"#).status, 200);
        let page = server.runtime.scan_collection("t", None, 10).expect("scan");
        assert_eq!(page.items.len(), 1, "a refused document is not there");
        let first = page.items[0].logical_id().raw();
        assert!(has_lifetime(&server, first));

        // Without `body` every name is a field.
        assert_eq!(post(r#"{"id": 2, "ttl": 3, "title": "x"}"#).status, 200);
        let page = server.runtime.scan_collection("t", None, 10).expect("scan");
        let mut ids = page.items.iter().map(|item| item.logical_id().raw());
        let second = ids.find(|id| *id != first).expect("the second");
        assert!(!has_lifetime(&server, second));
        assert!(read_all(&server).contains(r#""ttl":3"#));

        // A document that is replaced as a whole.
        let put =
            |body: &str| server.handle_replace_document("t", second, body.as_bytes().to_vec());
        assert_eq!(put(r#"{"body": {"id": 3}, "title": "x"}"#).status, 400);
        let answer = put(r#"{"body": {"id": 3}, "ttl": "30m"}"#);
        assert_eq!(answer.status, 200, "{}", text(&answer));
        assert!(has_lifetime(&server, second));
    }

    /// The names beside `value` set the lifetime of a key, or are refused.
    #[test]
    fn a_key_gets_the_lifetime_that_stands_beside_its_value() {
        let server = make_server();
        let put = |body: &str| server.handle_put_kv("keys", "a", body.as_bytes().to_vec());
        assert_eq!(put(r#"{"value": 0}"#).status, 201);
        assert_eq!(put(r#"{"value": 1, "note": 2}"#).status, 400);
        assert_eq!(put(r#"{"value": 1, "ttl": "gold"}"#).status, 400);
        let read = kv_response(&server, "keys", "a");
        assert_eq!(read.get("value").and_then(JsonValue::as_f64), Some(0.0));

        let answer = put(r#"{"value": {"f": 1}, "ttl": "30m"}"#);
        assert_eq!(answer.status, 200, "{}", text(&answer));
        assert_eq!(server.handle_get_kv("keys", "a").status, 200);
        let patch = |body: &str| server.handle_patch_kv("keys", "a", body.as_bytes().to_vec());
        for change in [r#"{"f": 2}"#, r#"{"ttl": "30m"}"#] {
            let answer = patch(change);
            assert_eq!(answer.status, 400, "{change}: {}", text(&answer));
        }

        assert_eq!(put(r#"{"value": 1, "ttl_ms": 1}"#).status, 200);
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(server.handle_get_kv("keys", "a").status, 404, "it is over");
    }

    /// `_ttl` sets a lifetime, unless the table has a column with this name.
    #[test]
    fn a_declared_column_can_have_the_name_of_a_lifetime() {
        for (columns, is_column) in [("id INT", false), ("id INT, _ttl INT", true)] {
            let create = format!("CREATE TABLE t ({columns})");
            let insert = "INSERT INTO t (id, _ttl) VALUES (1, 1000)";
            let (server, id) = server_with(&[&create, insert]);
            assert_eq!(has_lifetime(&server, id), !is_column, "{columns}");
            let update = "UPDATE t SET _ttl = 2000 WHERE id = 1";
            server.runtime.execute_query(update).expect(update);
            assert_eq!(has_lifetime(&server, id), !is_column, "{columns}");
            let read = "SELECT id FROM t WHERE _ttl = 2000";
            let read = server.runtime.execute_query(read).expect(read);
            if is_column {
                assert_eq!(read.result.records.len(), 1, "the value is stored");
            }
        }
    }
}
