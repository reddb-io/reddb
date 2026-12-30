use super::*;
use crate::application::entity_payload::{self, json_string_array_field, parse_kv_value};
use crate::application::patch_payload::{check_patch_of_a_key, lifetime_of_a_key, new_document};
use crate::application::{
    CreateRowInput, CreateRowsBatchInput, CreateTreeInput, DeleteTreeNodeInput, DropTreeInput,
    EntityUseCases, InsertTreeNodeInput, MoveTreeNodeInput, OperationContext, RebalanceTreeInput,
    RuntimeEntityPortCtx, TreeNodeInput, TreePositionInput, ValidateTreeInput,
};
use crate::presentation::{entity_json, query_result_json};
use crate::runtime::ai::batch_client::AiBatchClient;
use crate::runtime::batch_insert::BatchTransaction;
use crate::runtime::impl_kv::KvAtomicOps;
use crate::runtime::write_gate::WriteKind;
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::server::header_escape_guard::HeaderEscapeGuard;
use crate::server::transport::{map_runtime_error, run_use_case};

fn try_http(f: impl FnOnce() -> Result<HttpResponse, HttpResponse>) -> HttpResponse {
    f().unwrap_or_else(|r| r)
}

fn bad_req(err: impl std::fmt::Display) -> HttpResponse {
    json_error(400, err.to_string())
}

fn runtime_err(err: &RedDBError) -> HttpResponse {
    let (status, msg) = map_runtime_error(err);
    json_error(status, msg)
}

fn created_entity_response(result: RedDBResult<CreateEntityOutput>) -> HttpResponse {
    match result {
        Ok(out) => json_response(200, entity_json::created_entity_output_json(&out)),
        Err(err) => bad_req(err),
    }
}

fn tree_response(result: RedDBResult<RuntimeQueryResult>, not_found_404: bool) -> HttpResponse {
    match result {
        Ok(res) => json_response(
            200,
            query_result_json::runtime_query_json(&res, &None, &None),
        ),
        Err(err @ RedDBError::NotFound(_)) if not_found_404 => json_error(404, err.to_string()),
        Err(err) => bad_req(err),
    }
}

fn positive_u64_field(payload: &JsonValue, field: &str) -> Result<u64, HttpResponse> {
    payload
        .get(field)
        .and_then(JsonValue::as_i64)
        .and_then(|v| u64::try_from(v).ok())
        .filter(|&v| v > 0)
        .ok_or_else(|| json_error(400, format!("field '{field}' must be a positive integer")))
}

fn to_entity_patch_ops(ops: &[PatchOperation]) -> Vec<PatchEntityOperation> {
    ops.iter()
        .map(|op| PatchEntityOperation {
            op: match op.op {
                PatchOperationType::Set => PatchEntityOperationType::Set,
                PatchOperationType::Replace => PatchEntityOperationType::Replace,
                PatchOperationType::Unset => PatchEntityOperationType::Unset,
            },
            path: op.path.clone(),
            value: op.value.clone(),
        })
        .collect()
}

fn create_entity_simple<I>(
    collection: &str,
    body: &[u8],
    parse: fn(String, &JsonValue) -> RedDBResult<I>,
    create: impl FnOnce(I) -> RedDBResult<CreateEntityOutput>,
) -> HttpResponse {
    try_http(|| {
        let payload = parse_json_body_allow_empty(body)?;
        let input = parse(collection.to_string(), &payload).map_err(bad_req)?;
        Ok(created_entity_response(create(input)))
    })
}

fn json_string_array(items: Vec<String>) -> JsonValue {
    JsonValue::Array(items.into_iter().map(JsonValue::String).collect())
}

fn create_rows_batch(
    runtime: &RedDBRuntime,
    collection: &str,
    rows: Vec<CreateRowInput>,
) -> RedDBResult<Vec<CreateEntityOutput>> {
    EntityUseCases::new(runtime).create_rows_batch(CreateRowsBatchInput {
        collection: collection.to_string(),
        rows,
        suppress_events: false,
    })
}

impl RedDBServer {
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

    fn run_kv_write<T>(&self, f: impl FnOnce(KvAtomicOps<'_>) -> RedDBResult<T>) -> RedDBResult<T> {
        self.runtime
            .check_direct_write()
            .and_then(|()| f(KvAtomicOps::new(&self.runtime)))
    }

    fn create_dml_entity<I>(
        &self,
        collection: &str,
        body: &[u8],
        parse: fn(String, &JsonValue) -> RedDBResult<I>,
        create: impl FnOnce(&OperationContext, I) -> RedDBResult<CreateEntityOutput>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(body)?;
            let input = parse(collection.to_string(), &payload).map_err(bad_req)?;
            let ctx = self
                .build_write_context(WriteKind::Dml, None, None)
                .map_err(|err| json_error(403, err.to_string()))?;
            Ok(run_use_case(
                move || {
                    self.runtime.check_direct_write()?;
                    create(&ctx, input)
                },
                entity_json::created_entity_output_json,
            ))
        })
    }

    pub(crate) fn handle_scan(
        &self,
        collection: &str,
        query: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let parse_u = |k: &str| query.get(k).and_then(|v| v.parse::<usize>().ok());
        let offset = parse_u("offset").unwrap_or(0);
        let limit = parse_u("limit")
            .unwrap_or(100)
            .max(1)
            .min(self.options.max_scan_limit);
        let collection = collection.to_string();
        run_use_case(
            move || {
                self.runtime
                    .scan_collection(&collection, Some(ScanCursor { offset }), limit)
            },
            entity_json::scan_page_json,
        )
    }

    pub(crate) fn handle_create_row(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        self.create_dml_entity(
            collection,
            &body,
            entity_payload::parse_client_row_input,
            |ctx, input| self.runtime.create_row_ctx(ctx, input),
        )
    }

    pub(crate) fn handle_create_node(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        self.create_dml_entity(
            collection,
            &body,
            entity_payload::parse_create_node_input,
            |ctx, input| self.runtime.create_node_ctx(ctx, input),
        )
    }

    pub(crate) fn handle_create_edge(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        create_entity_simple(
            collection,
            &body,
            entity_payload::parse_create_edge_input,
            |i| self.entity_use_cases().create_edge(i),
        )
    }

    pub(crate) fn handle_bulk_create(
        &self,
        collection: &str,
        body: Vec<u8>,
        handler: fn(&Self, &str, Vec<u8>) -> HttpResponse,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let items = payload
                .get("items")
                .and_then(JsonValue::as_array)
                .ok_or_else(|| {
                    json_error(400, "JSON body must contain an array field named 'items'")
                })?;
            if items.is_empty() {
                return Err(json_error(400, "field 'items' cannot be empty"));
            }
            let create = |(idx, item): (usize, &JsonValue)| {
                let item_body = json_to_vec(item).map_err(|e| {
                    json_error(
                        400,
                        format!("failed to encode bulk item at index {idx}: {e}"),
                    )
                })?;
                let resp = handler(self, collection, item_body);
                if resp.status >= 400 {
                    let msg = String::from_utf8_lossy(&resp.body);
                    return Err(json_error(
                        resp.status,
                        format!("bulk item {idx} failed: {msg}"),
                    ));
                }
                Ok::<_, HttpResponse>(
                    std::str::from_utf8(&resp.body)
                        .ok()
                        .and_then(|t| parse_json(t).ok())
                        .map_or(JsonValue::Null, JsonValue::from),
                )
            };
            let results: Vec<JsonValue> = self
                .runtime
                .store_whole_entity_list(items.len(), || {
                    items
                        .iter()
                        .enumerate()
                        .map(create)
                        .collect::<Result<Vec<JsonValue>, HttpResponse>>()
                })
                .map_err(|e| runtime_err(&e))??;
            let count = results.len() as f64;
            Ok(json_response(
                200,
                crate::json!({ "ok": true, "count": count, "items": JsonValue::Array(results) }),
            ))
        })
    }

    pub(crate) fn handle_bulk_create_rows_fast(
        &self,
        collection: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let (name, wants_ids) = match payload.get("items") {
                Some(_) => ("items", false),
                None if payload.get("rows").is_some() => ("rows", true),
                None => ("items", false),
            };
            let items = payload
                .get(name)
                .and_then(JsonValue::as_array)
                .ok_or_else(|| {
                    json_error(
                        400,
                        format!("JSON body must contain an array field named '{name}'"),
                    )
                })?;
            if items.is_empty() {
                return Err(json_error(400, format!("field '{name}' cannot be empty")));
            }
            let mut rows = Vec::with_capacity(items.len());
            for (idx, item) in items.iter().enumerate() {
                let row = entity_payload::parse_client_row_input(collection.to_string(), item)
                    .map_err(|e| json_error(400, format!("bulk item {idx} failed: {e}")))?;
                rows.push(row);
            }
            if let Some(auto_embed) = payload.get("auto_embed") {
                return Ok(self.handle_bulk_rows_with_embed(collection, rows, auto_embed));
            }
            let count = rows.len();
            let created = create_rows_batch(&self.runtime, collection, rows).map_err(bad_req)?;
            let mut obj = crate::json_map!({ "ok": true, "count": count as f64 });
            if wants_ids {
                let ids: Vec<_> = created
                    .iter()
                    .map(|r| crate::query_payload_render::exact_u64_to_json(r.id.raw()))
                    .collect();
                obj.insert("affected".to_string(), JsonValue::Number(count as f64));
                obj.insert("ids".to_string(), JsonValue::Array(ids.clone()));
                obj.insert("rids".to_string(), JsonValue::Array(ids));
            }
            Ok(json_response(200, JsonValue::Object(obj)))
        })
    }

    fn handle_bulk_rows_with_embed(
        &self,
        collection: &str,
        rows: Vec<CreateRowInput>,
        cfg: &JsonValue,
    ) -> HttpResponse {
        try_http(|| {
            let pstr = cfg
                .get("provider")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| json_error(400, "auto_embed.provider is required"))?;
            let fields: Vec<String> = cfg
                .get("fields")
                .and_then(JsonValue::as_array)
                .ok_or_else(|| json_error(400, "auto_embed.fields is required"))?
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            if fields.is_empty() {
                return Err(json_error(400, "auto_embed.fields cannot be empty"));
            }
            let provider = crate::ai::parse_provider(pstr).map_err(bad_req)?;
            if matches!(provider, crate::ai::AiProvider::Local) {
                return Err(runtime_err(&crate::ai::local_embeddings_unavailable_error()));
            }
            crate::ai::ensure_provider_supports_embeddings(&provider).map_err(bad_req)?;
            let model = crate::ai::resolve_embeddings_model_from_runtime(
                &self.runtime,
                &provider,
                cfg.get("model").and_then(JsonValue::as_str),
            );
            let crate::ai::AiConnection { api_key, api_base } =
                crate::ai::resolve_connection_from_runtime(&provider, None, &self.runtime)
                    .map_err(bad_req)?;
            let texts: Vec<String> = rows
                .iter()
                .map(|row| {
                    fields
                        .iter()
                        .filter_map(|f| {
                            row.fields
                                .iter()
                                .find(|(k, _)| k == f)
                                .and_then(|(_, v)| match v {
                                    Value::Text(t) if !t.is_empty() => Some(t.to_string()),
                                    _ => None,
                                })
                        })
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect();
            let client = AiBatchClient::from_runtime(&self.runtime);
            let handle = tokio::runtime::Handle::try_current()
                .map_err(|_| json_error(500, "AUTO EMBED requires a Tokio runtime context"))?;
            let embeddings = tokio::task::block_in_place(|| {
                handle.block_on(client.embed_batch_at(
                    &provider,
                    &model,
                    &api_key,
                    &api_base,
                    texts.clone(),
                ))
            })
            .map_err(|e| json_error(502, format!("embedding provider error: {e}")))?;

            let count = rows.len();
            create_rows_batch(&self.runtime, collection, rows).map_err(bad_req)?;
            let mut embedded = 0usize;
            for (combined, dense) in texts.iter().zip(embeddings) {
                if dense.is_empty() || combined.trim().is_empty() {
                    continue;
                }
                let input = CreateVectorInput {
                    collection: collection.to_string(),
                    dense,
                    content: Some(combined.clone()),
                    ..Default::default()
                };
                if self.entity_use_cases().create_vector(input).is_ok() {
                    embedded += 1;
                }
            }
            Ok(json_response(
                200,
                crate::json!({
                    "ok": true,
                    "created_count": count as f64,
                    "embedded_count": embedded as f64,
                    "provider_requests": 1.0,
                }),
            ))
        })
    }

    pub(crate) fn handle_batch_insert(
        &self,
        collection: &str,
        body: Vec<u8>,
        idempotency_key: Option<&str>,
    ) -> HttpResponse {
        use crate::runtime::batch_insert::BatchInsertError;
        let payload = match parse_json_body(&body) {
            Ok(p) => p,
            Err(r) => return r,
        };
        let Some(items) = payload.as_array() else {
            return batch_outcome_to_http(BatchOutcome::from_error(
                &BatchInsertError::BodyNotJsonArray,
            ));
        };
        batch_outcome_to_http(process_batch_insert(
            &self.runtime,
            collection,
            items,
            idempotency_key,
        ))
    }

    pub(crate) fn handle_create_vector(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        create_entity_simple(
            collection,
            &body,
            entity_payload::parse_create_vector_input,
            |i| self.entity_use_cases().create_vector(i),
        )
    }

    fn apply_entity_patch(
        &self,
        collection: &str,
        id: u64,
        payload: JsonValue,
        operations: Vec<PatchEntityOperation>,
        on_err: impl FnOnce(RedDBError) -> HttpResponse,
    ) -> HttpResponse {
        let input = PatchEntityInput {
            collection: collection.to_string(),
            id: EntityId::new(id),
            payload,
            operations,
        };
        match self.entity_use_cases().patch(input) {
            Ok(out) => json_response(200, entity_json::created_entity_output_json(&out)),
            Err(err @ RedDBError::NotFound(_)) => {
                json_error_code(404, "NOT_FOUND", err.to_string())
            }
            Err(err) => on_err(err),
        }
    }

    pub(crate) fn handle_patch_entity(
        &self,
        collection: &str,
        id: u64,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let parsed =
                parse_patch_payload(&payload).map_err(|e| patch_error_response(400, &e))?;
            if parsed.dry_run {
                return Ok(patch_dry_run_response(parsed.operations.len()));
            }
            let ops = to_entity_patch_ops(&parsed.operations);
            Ok(
                self.apply_entity_patch(collection, id, payload, ops, |err| {
                    patch_apply_error_response(400, &parsed.operations, err.to_string())
                }),
            )
        })
    }

    pub(crate) fn handle_replace_document(
        &self,
        collection: &str,
        id: u64,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body(&body)?;
            let (body_value, _) = new_document(&payload).map_err(bad_req)?;
            let mut beside = Map::new();
            if let (Some(object), true) = (payload.as_object(), payload.get("body").is_some()) {
                beside.clone_from(object);
                beside.remove("body");
            }
            let ops = vec![PatchEntityOperation {
                op: PatchEntityOperationType::Replace,
                path: vec!["body".to_string()],
                value: Some(body_value),
            }];
            Ok(self.apply_entity_patch(collection, id, JsonValue::Object(beside), ops, bad_req))
        })
    }

    pub(crate) fn handle_patch_kv(
        &self,
        collection: &str,
        key: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let parsed =
                parse_patch_payload(&payload).map_err(|e| patch_error_response(400, &e))?;
            check_patch_of_a_key(&payload)
                .map_err(|e| patch_apply_error_response(400, &[], e.to_string()))?;
            let entity_ops = to_entity_patch_ops(&parsed.operations);
            let mut json_value = JsonValue::Null;
            let mut apply = |current: &Value| -> Result<Value, HttpResponse> {
                json_value =
                    kv_value_to_json_value(current).map_err(|e| patch_error_response(400, &e))?;
                crate::application::entity::apply_patch_operations_to_json_public(
                    &mut json_value,
                    &entity_ops,
                )
                .map_err(|m| patch_apply_error_response(400, &parsed.operations, m))?;
                Ok(Value::Json(
                    crate::json::to_vec(&json_value).unwrap_or_default(),
                ))
            };
            let changed = if parsed.dry_run {
                self.entity_use_cases()
                    .get_kv(collection, key)
                    .map(|f| f.map(|(v, id)| apply(&v).map(|_| id)))
            } else {
                self.run_kv_write(|ops| ops.change(collection, key, apply))
            };
            Ok(match changed {
                Ok(None) => patch_error_response(
                    404,
                    &PatchValidationError::new("KV_KEY_NOT_FOUND", format!("key not found: {key}")),
                ),
                Ok(Some(Err(refused))) => refused,
                Ok(Some(Ok(_))) if parsed.dry_run => {
                    patch_dry_run_response(parsed.operations.len())
                }
                Ok(Some(Ok(id))) => json_response(
                    200,
                    crate::json!({
                        "ok": true,
                        "collection": collection.to_string(),
                        "key": key.to_string(),
                        "id": id.raw() as f64,
                        "value": json_value,
                    }),
                ),
                Err(err) => patch_apply_error_response(400, &parsed.operations, err.to_string()),
            })
        })
    }

    pub(crate) fn handle_get_kv(&self, collection: &str, key: &str) -> HttpResponse {
        self.local_collection_read(collection, || {
            match self.entity_use_cases().get_kv(collection, key) {
                Ok(Some((value, id))) => json_response(
                    200,
                    crate::json!({
                        "ok": true,
                        "collection": collection.to_string(),
                        "key": key.to_string(),
                        "value": entity_json::storage_value_to_json(&value),
                        "id": id.raw() as f64,
                    }),
                ),
                Ok(None) => json_error(404, format!("key not found: {key}")),
                Err(err) => bad_req(err),
            }
        })
    }

    pub(crate) fn handle_put_kv(&self, collection: &str, key: &str, body: Vec<u8>) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let value = parse_kv_value(&payload).map_err(bad_req)?;
            let tags = json_string_array_field(&payload, "tags").map_err(bad_req)?;
            let ttl_ms = lifetime_of_a_key(&payload, &["value", "tags"]).map_err(bad_req)?;
            let (created, id) = self
                .run_kv_write(|ops| ops.set_with_tags(collection, key, value, ttl_ms, &tags, false))
                .map_err(bad_req)?;
            Ok(json_response(
                if created { 201 } else { 200 },
                crate::json!({
                    "ok": true,
                    "id": id.raw() as f64,
                    "created": created,
                    "tags": json_string_array(tags),
                }),
            ))
        })
    }

    pub(crate) fn handle_invalidate_kv_tags(
        &self,
        collection: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let tags = json_string_array_field(&payload, "tags").map_err(bad_req)?;
            if tags.is_empty() {
                return Err(json_error(
                    400,
                    "field 'tags' must contain at least one string",
                ));
            }
            let count = self
                .run_kv_write(|ops| ops.invalidate_tags(collection, &tags))
                .map_err(bad_req)?;
            Ok(json_response(
                200,
                crate::json!({
                    "ok": true,
                    "invalidated": count as f64,
                    "tags": json_string_array(tags),
                }),
            ))
        })
    }

    pub(crate) fn handle_delete_kv(&self, collection: &str, key: &str) -> HttpResponse {
        match self.entity_use_cases().delete_kv(collection, key) {
            Ok(true) => json_response(
                200,
                crate::json!({ "ok": true, "deleted": true, "key": key.to_string() }),
            ),
            Ok(false) => json_error(404, format!("key not found: {key}")),
            Err(err) => bad_req(err),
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
        try_http(|| {
            crate::runtime::impl_kv::reject_red_config_kv(collection)
                .map_err(|err| json_error(403, err.to_string()))?;
            let since_lsn = match query.get("since_lsn").map(|v| v.parse::<u64>()) {
                None => self.runtime.cdc_current_lsn(),
                Some(Ok(v)) => v,
                Some(Err(_)) => {
                    return Err(json_error(
                        400,
                        "since_lsn must be an unsigned 64-bit integer",
                    ));
                }
            };
            let limit = query
                .get("limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(100)
                .clamp(1, 1000);
            let (events, scanned_through) = match key.strip_suffix(".*") {
                Some(p) => self
                    .runtime
                    .kv_watch_batch_since_prefix(collection, p, since_lsn, limit),
                None => self
                    .runtime
                    .kv_watch_batch_since(collection, key, since_lsn, limit),
            }
            .map_err(|e| runtime_err(&e))?;

            let mut body = Vec::new();
            for event in events {
                let encoded = crate::json::to_string(&event.to_json_value())
                    .map_err(|_| json_error(500, "failed to encode KV watch event"))?;
                body.extend_from_slice(b"event: kv\ndata: ");
                body.extend_from_slice(encoded.as_bytes());
                body.extend_from_slice(b"\n\n");
            }
            const NEXT_LSN: &str = "X-RedDB-Next-LSN";
            let hdr = |v: &str| HeaderEscapeGuard::header_value(v).expect("valid header");
            Ok(HttpResponse {
                status: 200,
                body: body.into(),
                content_type: "text/event-stream",
                extra_headers: vec![
                    ("Cache-Control", hdr("no-store")),
                    (NEXT_LSN, hdr(&scanned_through.to_string())),
                    ("Access-Control-Expose-Headers", hdr(NEXT_LSN)),
                ],
            })
        })
    }

    pub(crate) fn handle_create_document(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body(&body)?;
            let (body_value, lifetime) = new_document(&payload).map_err(bad_req)?;
            let mut metadata = payload
                .get("metadata")
                .map(parse_tree_metadata)
                .transpose()
                .map_err(bad_req)?
                .unwrap_or_default();
            metadata.extend(lifetime);
            Ok(created_entity_response(
                self.entity_use_cases()
                    .create_document(CreateDocumentInput {
                        collection: collection.to_string(),
                        body: body_value,
                        metadata,
                        node_links: Vec::new(),
                        vector_links: Vec::new(),
                    }),
            ))
        })
    }

    pub(crate) fn handle_get_entity(&self, collection: &str, id: u64) -> HttpResponse {
        match self
            .runtime
            .get_collection_entity(collection, EntityId::new(id))
        {
            Ok(Some(entity)) => json_response(200, entity_json::entity_json(&entity)),
            Ok(None) => json_error(404, format!("entity not found: {id}")),
            Err(err) => json_error(403, err.to_string()),
        }
    }

    pub(crate) fn handle_delete_entity(&self, collection: &str, id: u64) -> HttpResponse {
        let input = DeleteEntityInput {
            collection: collection.to_string(),
            id: EntityId::new(id),
        };
        match self.entity_use_cases().delete(input) {
            Ok(out) if out.deleted => json_response(
                200,
                crate::json!({ "ok": true, "deleted": true, "id": id as f64 }),
            ),
            Ok(_) => json_error(404, format!("entity not found: {id}")),
            Err(err) => bad_req(err),
        }
    }

    pub(crate) fn handle_create_tree(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let name = json_string_field(&payload, "name")
                .ok_or_else(|| json_error(400, "field 'name' is required"))?;
            let root_json = payload
                .get("root")
                .ok_or_else(|| json_error(400, "field 'root' is required"))?;
            let root = parse_tree_node_input(root_json, false).map_err(bad_req)?;
            let default_max_children = payload
                .get("default_max_children")
                .or_else(|| payload.get("max_children"))
                .and_then(JsonValue::as_i64)
                .and_then(|v| usize::try_from(v).ok())
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    json_error(
                        400,
                        "field 'default_max_children' must be a positive integer",
                    )
                })?;
            let input = CreateTreeInput {
                collection: collection.to_string(),
                name,
                root,
                default_max_children,
                if_not_exists: json_bool_field(&payload, "if_not_exists").unwrap_or(false),
            };
            Ok(tree_response(
                self.tree_use_cases().create_tree(input),
                false,
            ))
        })
    }

    pub(crate) fn handle_drop_tree(&self, collection: &str, tree_name: &str) -> HttpResponse {
        let input = DropTreeInput {
            collection: collection.to_string(),
            name: tree_name.to_string(),
            if_exists: false,
        };
        tree_response(self.tree_use_cases().drop_tree(input), true)
    }

    pub(crate) fn handle_tree_insert_node(
        &self,
        collection: &str,
        tree_name: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let parent_id = positive_u64_field(&payload, "parent_id")?;
            let node = parse_tree_node_input(payload.get("node").unwrap_or(&payload), true)
                .map_err(bad_req)?;
            let position = parse_tree_position_input(&payload).map_err(bad_req)?;
            let input = InsertTreeNodeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                parent_id,
                node,
                position,
            };
            Ok(tree_response(
                self.tree_use_cases().insert_node(input),
                true,
            ))
        })
    }

    pub(crate) fn handle_tree_move(
        &self,
        collection: &str,
        tree_name: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let node_id = positive_u64_field(&payload, "node_id")?;
            let parent_id = positive_u64_field(&payload, "parent_id")?;
            let position = parse_tree_position_input(&payload).map_err(bad_req)?;
            let input = MoveTreeNodeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                node_id,
                parent_id,
                position,
            };
            Ok(tree_response(self.tree_use_cases().move_node(input), true))
        })
    }

    pub(crate) fn handle_tree_delete_node(
        &self,
        collection: &str,
        tree_name: &str,
        node_id: u64,
    ) -> HttpResponse {
        let input = DeleteTreeNodeInput {
            collection: collection.to_string(),
            tree_name: tree_name.to_string(),
            node_id,
        };
        tree_response(self.tree_use_cases().delete_node(input), true)
    }

    pub(crate) fn handle_tree_validate(&self, collection: &str, tree_name: &str) -> HttpResponse {
        let input = ValidateTreeInput {
            collection: collection.to_string(),
            tree_name: tree_name.to_string(),
        };
        tree_response(self.tree_use_cases().validate(input), true)
    }

    pub(crate) fn handle_tree_rebalance(
        &self,
        collection: &str,
        tree_name: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        try_http(|| {
            let payload = parse_json_body_allow_empty(&body)?;
            let input = RebalanceTreeInput {
                collection: collection.to_string(),
                tree_name: tree_name.to_string(),
                dry_run: json_bool_field(&payload, "dry_run").unwrap_or(false),
            };
            Ok(tree_response(self.tree_use_cases().rebalance(input), true))
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BatchOutcome {
    pub status: u16,
    pub body: Vec<u8>,
}

impl BatchOutcome {
    fn ok(count: usize) -> Self {
        Self {
            status: 200,
            body: crate::json!({ "ok": true, "count": count as f64 })
                .to_string_compact()
                .into_bytes(),
        }
    }

    pub(crate) fn from_error(err: &crate::runtime::batch_insert::BatchInsertError) -> Self {
        let mut object = crate::json_map!({ "ok": false, "code": err.code().to_string() });
        let message = err.message();
        let tainted = crate::json_field::SerializedJsonField::tainted(&message);
        object.insert("error".to_string(), tainted.clone());
        object.insert("message".to_string(), tainted);
        if let Some(index) = err.row_index() {
            object.insert("row_index".to_string(), JsonValue::Number(index as f64));
        }
        Self {
            status: err.http_status(),
            body: JsonValue::Object(object).to_string_compact().into_bytes(),
        }
    }

    fn from_runtime_error(err: &RedDBError) -> Self {
        let message = err.to_string();
        Self {
            status: 400,
            body: crate::json!({
                "ok": false,
                "error": crate::json_field::SerializedJsonField::tainted(&message),
            })
            .to_string_compact()
            .into_bytes(),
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

pub(crate) fn process_batch_insert(
    runtime: &RedDBRuntime,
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
    let cache_key = idempotency_key.filter(|k| !k.is_empty());
    let conn_id = crate::runtime::execution_context::current_connection_id();
    if cache_key.is_some() && runtime.connection_in_transaction(conn_id) {
        return BatchOutcome::from_runtime_error(&RedDBError::invalid_op(
            "batch Idempotency-Key is autocommit-only",
        ));
    }
    let lookup = |key: &str, now: u64| match lookup_durable_receipt(runtime, collection, key, now) {
        Ok(Some(r)) => Some(BatchOutcome {
            status: r.status,
            body: r.body,
        }),
        Ok(None) => None,
        Err(err) => Some(BatchOutcome::from_runtime_error(&err)),
    };
    if let Some(hit) = cache_key.and_then(|key| lookup(key, now_ms)) {
        return hit;
    }
    if items.len() > config.max_rows {
        return BatchOutcome::from_error(&BatchInsertError::BatchTooLarge {
            limit: config.max_rows,
            got: items.len(),
        });
    }
    let mut row_inputs = Vec::with_capacity(items.len());
    let store = runtime.db().store();
    for (index, item) in items.iter().enumerate() {
        let input = match entity_payload::parse_create_row_input(collection.to_string(), item) {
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
        let _commit = lock_durable_commit(collection, key);
        if let Some(hit) = lookup(key, unix_time_ms()) {
            return hit;
        }
        let outcome = BatchOutcome::ok(count);
        let window_ms = u64::try_from(config.idempotency_window.as_millis()).unwrap_or(u64::MAX);
        let expires_at_ms = unix_time_ms().saturating_add(window_ms);
        return match commit_batch_with_durable_receipt(
            runtime,
            collection,
            row_inputs,
            key,
            &outcome,
            expires_at_ms,
        ) {
            Ok(()) => outcome,
            Err(error) => match lookup_durable_receipt(runtime, collection, key, unix_time_ms()) {
                Ok(Some(r)) => BatchOutcome {
                    status: r.status,
                    body: r.body,
                },
                _ => BatchOutcome::from_runtime_error(&error),
            },
        };
    }

    match create_rows_batch(runtime, collection, row_inputs) {
        Ok(_) => BatchOutcome::ok(count),
        Err(err) => BatchOutcome::from_runtime_error(&err),
    }
}

fn commit_batch_with_durable_receipt(
    runtime: &RedDBRuntime,
    collection: &str,
    rows: Vec<CreateRowInput>,
    idempotency_key: &str,
    outcome: &BatchOutcome,
    expires_at_ms: u64,
) -> RedDBResult<()> {
    let transaction = BatchTransaction::begin(runtime)?;
    runtime.with_deferred_store_wal_if_transaction(|| {
        create_rows_batch(runtime, collection, rows)?;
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

fn schema_validate_row(
    store: &crate::storage::unified::UnifiedStore,
    input: &CreateRowInput,
) -> Option<String> {
    use crate::runtime::analytics_schema_registry as reg;
    let text_field = |name: &str| {
        input.fields.iter().find_map(|(k, v)| match v {
            Value::Text(t) if k.eq_ignore_ascii_case(name) => Some(t.to_string()),
            _ => None,
        })
    };
    let event_name = text_field("event_name")?;
    reg::latest(store, &event_name)?;
    let payload_json = text_field("payload").unwrap_or_else(|| "{}".to_string());
    reg::validate(store, &event_name, &payload_json)
        .err()
        .map(|err| reg::validation_error_to_reddb(err).to_string())
}

fn parse_tree_node_input(
    payload: &JsonValue,
    allow_max_children: bool,
) -> Result<TreeNodeInput, String> {
    let JsonValue::Object(obj) = payload else {
        return Err("tree node payload must be a JSON object".to_string());
    };
    let label = obj
        .get("label")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .ok_or_else(|| "field 'label' is required".to_string())?;
    let node_type = obj
        .get("node_type")
        .or_else(|| obj.get("type"))
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let properties = obj
        .get("properties")
        .map(parse_tree_properties)
        .transpose()?
        .unwrap_or_default();
    let metadata = obj
        .get("metadata")
        .map(parse_tree_metadata)
        .transpose()?
        .unwrap_or_default();
    let max_children = allow_max_children
        .then(|| {
            obj.get("max_children")
                .and_then(JsonValue::as_i64)
                .and_then(|v| usize::try_from(v).ok())
        })
        .flatten();
    Ok(TreeNodeInput {
        label,
        node_type,
        properties,
        metadata,
        max_children,
    })
}

fn parse_tree_object_field<T>(
    payload: &JsonValue,
    field: &str,
    item_label: &str,
    convert: fn(&JsonValue) -> RedDBResult<T>,
) -> Result<Vec<(String, T)>, String> {
    let JsonValue::Object(obj) = payload else {
        return Err(format!("field '{field}' must be an object"));
    };
    obj.iter()
        .map(|(k, v)| {
            convert(v)
                .map(|v| (k.clone(), v))
                .map_err(|e| format!("invalid {item_label} '{k}': {e}"))
        })
        .collect()
}

fn parse_tree_properties(payload: &JsonValue) -> Result<Vec<(String, Value)>, String> {
    parse_tree_object_field(
        payload,
        "properties",
        "property",
        crate::application::entity::json_to_storage_value,
    )
}

fn parse_tree_metadata(payload: &JsonValue) -> Result<Vec<(String, MetadataValue)>, String> {
    parse_tree_object_field(
        payload,
        "metadata",
        "metadata",
        crate::application::entity::json_to_metadata_value,
    )
}

fn parse_tree_position_input(payload: &JsonValue) -> Result<TreePositionInput, String> {
    match payload.get("position") {
        None | Some(JsonValue::Null) => Ok(TreePositionInput::Last),
        Some(JsonValue::String(v)) if v.eq_ignore_ascii_case("first") => {
            Ok(TreePositionInput::First)
        }
        Some(JsonValue::String(v)) if v.eq_ignore_ascii_case("last") => Ok(TreePositionInput::Last),
        Some(JsonValue::Integer(v)) if *v >= 0 => Ok(TreePositionInput::Index(*v as usize)),
        Some(JsonValue::Number(v)) if *v >= 0.0 && v.fract().abs() < f64::EPSILON => {
            Ok(TreePositionInput::Index(*v as usize))
        }
        Some(_) => Err("field 'position' must be 'first', 'last', or an integer".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};

    fn make_server() -> RedDBServer {
        RedDBServer::new(RedDBRuntime::mem())
    }

    fn resp_text(r: &HttpResponse) -> String {
        String::from_utf8_lossy(&r.body).into_owned()
    }

    fn resp_json(r: &HttpResponse) -> JsonValue {
        parse_json(std::str::from_utf8(&r.body).unwrap())
            .unwrap()
            .into()
    }

    fn jstr<'a>(v: &'a JsonValue, k: &str) -> Option<&'a str> {
        v.get(k).and_then(JsonValue::as_str)
    }

    fn jf64(v: &JsonValue, k: &str) -> Option<f64> {
        v.get(k).and_then(JsonValue::as_f64)
    }

    fn kv_response(s: &RedDBServer, col: &str, key: &str) -> JsonValue {
        let r = s.handle_get_kv(col, key);
        assert_eq!(r.status, 200);
        resp_json(&r)
    }

    fn kv_str(s: &RedDBServer, col: &str, key: &str) -> Option<String> {
        jstr(&kv_response(s, col, key), "value").map(str::to_string)
    }

    fn kv_f64(s: &RedDBServer, col: &str, key: &str) -> Option<f64> {
        jf64(&kv_response(s, col, key), "value")
    }

    fn get_kv_status(s: &RedDBServer, col: &str, key: &str) -> u16 {
        s.handle_get_kv(col, key).status
    }

    fn put_kv_status(s: &RedDBServer, col: &str, key: &str, body: &str) -> u16 {
        s.handle_put_kv(col, key, body.as_bytes().to_vec()).status
    }

    fn patch_kv_status(s: &RedDBServer, col: &str, key: &str, body: &str) -> u16 {
        s.handle_patch_kv(col, key, body.as_bytes().to_vec()).status
    }

    fn enable_versioning(s: &RedDBServer, col: &str) {
        crate::application::VcsUseCases::new(&s.runtime)
            .set_versioned(col, true)
            .unwrap();
    }

    fn scan_text(s: &RedDBServer, col: &str) -> String {
        resp_text(&s.handle_scan(col, &BTreeMap::new()))
    }

    fn patch_t(s: &RedDBServer, id: u64, body: &str) -> HttpResponse {
        s.handle_patch_entity("t", id, body.as_bytes().to_vec())
    }

    fn exec_sql(s: &RedDBServer, sql: &str) -> crate::runtime::RuntimeQueryResult {
        s.runtime.execute_query(sql).expect(sql)
    }

    #[test]
    fn kv_watch_cursor_advances_across_filtered_pages() {
        let s = make_server();
        exec_sql(&s, "CREATE KV prices");
        let start = s.runtime.cdc_current_lsn();
        exec_sql(&s, "KV PUT prices.x = 1");
        exec_sql(&s, "KV PUT prices.y = 2");
        let middle = s.runtime.cdc_current_lsn();
        let limit = middle - start;
        exec_sql(&s, "KV PUT prices.fare42 = 95");
        exec_sql(&s, "KV PUT prices.z = 3");
        let end = s.runtime.cdc_current_lsn();
        assert!(start < middle && middle < end);

        let page = |key: &str, since: Option<u64>| {
            let mut q = BTreeMap::from([("limit".to_string(), limit.to_string())]);
            if let Some(lsn) = since {
                q.insert("since_lsn".to_string(), lsn.to_string());
            }
            let r = s.handle_watch_kv("prices", key, &q);
            assert_eq!(r.status, 200);
            assert_eq!(r.content_type, "text/event-stream");
            let wire = String::from_utf8(r.to_http_bytes()).unwrap();
            let (head, body) = wire.split_once("\r\n\r\n").unwrap();
            assert!(head.contains("Cache-Control: no-store"));
            assert!(head.contains("Access-Control-Expose-Headers: X-RedDB-Next-LSN"));
            let cursor: u64 = head
                .lines()
                .find_map(|l| l.strip_prefix("X-RedDB-Next-LSN: "))
                .unwrap()
                .parse()
                .unwrap();
            (cursor, body.to_owned())
        };
        for key in ["fare42", "fare.*"] {
            assert_eq!(page(key, None), (end, String::new()));
            for invalid in ["-1", "18446744073709551616", ""] {
                let q = BTreeMap::from([("since_lsn".to_owned(), invalid.to_owned())]);
                assert_eq!(s.handle_watch_kv("prices", key, &q).status, 400);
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
        let s = make_server();
        let rt = &s.runtime;
        rt.exec("CREATE KV prices");
        let since = rt.cdc_current_lsn();
        rt.exec("KV PUT prices.fare42 = 95");
        rt.cdc_emit_kv(
            crate::replication::cdc::ChangeOperation::Update,
            "prices",
            "fare42",
            1,
            Some(JsonValue::Number(95.0)),
            Some(JsonValue::Number(f64::NAN)),
        );
        let q = BTreeMap::from([("since_lsn".to_string(), since.to_string())]);
        for key in ["fare42", "fare.*"] {
            let r = s.handle_watch_kv("prices", key, &q);
            assert_eq!(r.status, 500);
            assert_eq!(r.content_type, "application/json");
            let wire = String::from_utf8(r.to_http_bytes()).unwrap();
            assert!(wire.contains("failed to encode KV watch event"));
            assert!(!wire.contains("event: kv") && !wire.contains("X-RedDB-Next-LSN"));
        }
    }

    #[test]
    fn kv_watch_decodes_the_prefix_marker_once() {
        let s = make_server();
        exec_sql(&s, "CREATE KV prices");
        exec_sql(&s, "KV PUT prices.fare42 = 95");
        for route in ["/collections/prices/kv", "/v1/kv/prices"] {
            for (key, matches) in [("fare.%2A", true), ("fare.%252A", false)] {
                let r = s.route(HttpRequest {
                    method: "GET".into(),
                    path: format!("{route}/{key}/watch"),
                    query: BTreeMap::from([("since_lsn".into(), "0".into())]),
                    headers: BTreeMap::new(),
                    body: Vec::new(),
                });
                assert_eq!(r.status, 200);
                assert_eq!(resp_text(&r).contains(r#""key":"fare42""#), matches);
            }
        }
    }

    type Create = fn(&RedDBServer, &str, Vec<u8>) -> HttpResponse;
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

    fn bulk(s: &RedDBServer, name: &str, create: Create, items: &str) -> HttpResponse {
        s.handle_bulk_create(
            name,
            format!(r#"{{"items": [{items}]}}"#).into_bytes(),
            create,
        )
    }

    fn how_many(rt: &RedDBRuntime, name: &str) -> usize {
        rt.execute_query(&format!("SELECT * FROM {name}"))
            .expect(name)
            .result
            .records
            .len()
    }

    #[test]
    fn a_list_is_stored_whole_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("lists.rdb")))
                .unwrap()
        };
        let s = RedDBServer::new(open());
        for (name, make, create, good, bad) in LISTS {
            exec_sql(&s, make);
            let refused = bulk(&s, name, create, &format!("{good}, {bad}"));
            assert!(refused.status >= 400 && resp_text(&refused).contains("bulk item 2 failed"));
            assert_eq!(how_many(&s.runtime, name), 0);
            let stored = bulk(&s, name, create, good);
            assert_eq!(stored.status, 200);
            assert!(resp_text(&stored).contains(r#""count":2"#));
            assert_eq!(how_many(&s.runtime, name), 2);
            assert_eq!(bulk(&s, &format!("new_{name}"), create, good).status, 200);
        }
        drop(s);
        let rt = open();
        for (name, ..) in LISTS {
            assert_eq!(how_many(&rt, name), 2);
            assert_eq!(how_many(&rt, &format!("new_{name}")), 2);
        }
    }

    #[test]
    fn a_refused_list_leaves_the_open_transaction_alone() {
        let s = make_server();
        let _req = crate::runtime::request_connection::RequestConnection::enter(&s.runtime);
        for (name, make, create, good, bad) in LISTS {
            exec_sql(&s, make);
            exec_sql(&s, "BEGIN");
            assert_eq!(bulk(&s, name, create, good).status, 200);
            assert!(bulk(&s, name, create, &format!("{good}, {bad}")).status >= 400);
            exec_sql(&s, "COMMIT");
            assert_eq!(how_many(&s.runtime, name), 2);
        }
    }

    #[test]
    fn rest_kv_index_preserves_response_and_collection_scope() {
        let s = make_server();
        for (col, val) in [("first", "one"), ("second", "two")] {
            assert_eq!(
                put_kv_status(&s, col, "app:flag", &format!(r#"{{"value":"{val}"}}"#)),
                201
            );
            let r = kv_response(&s, col, "app:flag");
            assert_eq!(r.get("ok"), Some(&JsonValue::Bool(true)));
            assert_eq!(jstr(&r, "collection"), Some(col));
            assert_eq!(jstr(&r, "key"), Some("app:flag"));
            assert_eq!(jstr(&r, "value"), Some(val));
            assert!(jf64(&r, "id").is_some());
        }
        assert_eq!(get_kv_status(&s, "first", "absent"), 404);
        assert_eq!(get_kv_status(&s, "missing", "app:flag"), 404);
        assert!(s.runtime.db().store().get_collection("missing").is_none());
        assert_eq!(
            put_kv_status(&s, "first", "app:flag", r#"{"value":null}"#),
            200
        );
        assert_eq!(
            kv_response(&s, "first", "app:flag").get("value"),
            Some(&JsonValue::Null)
        );
        assert!(s.entity_use_cases().delete_kv("first", "app:flag").unwrap());
        assert_eq!(get_kv_status(&s, "first", "app:flag"), 404);
        assert_eq!(kv_str(&s, "second", "app:flag").as_deref(), Some("two"));
    }

    #[test]
    fn rest_kv_index_reads_compact_rows_and_missing_values_after_seal() {
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        let s = make_server();
        let store = s.runtime.db().store();
        store.create_collection("compact_keys").unwrap();
        let mgr = store.get_collection("compact_keys").unwrap();
        for (id, key, vals, names) in [
            (
                1,
                "present",
                vec![Value::Integer(42)],
                vec!["value".to_string()],
            ),
            (2, "without_value", Vec::new(), Vec::new()),
        ] {
            let mut e = UnifiedEntity::table_row(EntityId::new(id), "compact_keys", 1, Vec::new());
            let mut fields = vec![Value::text(key)];
            fields.extend(vals);
            let mut field_names = vec!["key".to_string()];
            field_names.extend(names);
            e.data = EntityData::Row(RowData::with_names(fields, field_names));
            mgr.insert(e).unwrap();
        }
        mgr.force_seal().unwrap();
        assert_eq!(kv_f64(&s, "compact_keys", "present"), Some(42.0));
        assert_eq!(
            kv_response(&s, "compact_keys", "without_value").get("value"),
            Some(&JsonValue::Null)
        );
    }

    #[test]
    fn rest_kv_index_retains_read_contract_validation() {
        let s = make_server();
        s.runtime.exec("CREATE TABLE typed (item TEXT)");
        let r = s.handle_get_kv("typed", "missing");
        assert_eq!(r.status, 400);
        assert!(resp_text(&r).contains("does not allow 'kv' reads"));
        s.runtime.exec("KV PUT legacy.'key' = 'value'");
        let db = s.runtime.db();
        let mut contract = db.collection_contract("legacy").unwrap();
        contract.declared_model = crate::catalog::CollectionModel::Document;
        db.save_collection_contract(contract).unwrap();
        assert_eq!(kv_str(&s, "legacy", "key").as_deref(), Some("value"));
    }

    #[test]
    fn rest_kv_index_resolves_latest_version_and_tombstone() {
        let s = make_server();
        s.runtime.exec("KV PUT versioned.'key' = 'initial'");
        enable_versioning(&s, "versioned");
        s.runtime.exec("KV PUT versioned.'key' = 'latest'");
        assert_eq!(kv_str(&s, "versioned", "key").as_deref(), Some("latest"));
        s.runtime.exec("KV DELETE versioned.'key'");
        assert_eq!(get_kv_status(&s, "versioned", "key"), 404);
    }

    #[test]
    fn rest_kv_index_applies_snapshot_before_projecting_values() {
        use crate::runtime::execution_context::{CurrentSnapshotGuard, SnapshotContext};
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        use std::collections::HashSet;

        let s = make_server();
        s.runtime.exec("KV PUT snapshots.seed = 0");
        enable_versioning(&s, "snapshots");
        let mgr = s.runtime.db().store().get_collection("snapshots").unwrap();
        let tx = s.runtime.snapshot_manager();
        let initial = tx.begin();
        tx.commit(initial);
        let pending = tx.begin();
        let reader = tx.begin();
        let snapshot = tx.snapshot(reader);
        let replacement = tx.begin();
        tx.commit(replacement);
        for (id, key, val, xmin, xmax) in [
            (1000, "changed", "old", initial, replacement),
            (1001, "deleted", "old", initial, replacement),
            (1002, "changed", "new", replacement, 0),
            (1003, "pending", "uncommitted", pending, 0),
        ] {
            let mut e = UnifiedEntity::table_row(EntityId::new(id), "snapshots", id, Vec::new());
            let row = RowData::with_names(
                vec![Value::text(key), Value::text(val)],
                vec!["key".into(), "value".into()],
            );
            e.data = EntityData::Row(row);
            e.set_xmin(xmin);
            e.set_xmax(xmax);
            mgr.insert(e).unwrap();
            mgr.force_seal().unwrap();
        }
        {
            let _snap = CurrentSnapshotGuard::install(SnapshotContext {
                branch: None,
                snapshot,
                manager: tx.clone(),
                own_xids: HashSet::new(),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            });
            for key in ["changed", "deleted"] {
                assert_eq!(kv_str(&s, "snapshots", key).as_deref(), Some("old"));
            }
            assert_eq!(get_kv_status(&s, "snapshots", "pending"), 404);
        }
        tx.commit(reader);
        tx.rollback(pending);
        assert_eq!(kv_str(&s, "snapshots", "changed").as_deref(), Some("new"));
        assert_eq!(get_kv_status(&s, "snapshots", "deleted"), 404);
    }

    #[test]
    fn a_bulk_call_stops_at_a_node_whose_edge_is_refused() {
        let s = make_server();
        for sql in [
            "CREATE GRAPH net",
            "CREATE POLICY nodes ON NODES OF net USING (true)",
            "CREATE POLICY edges ON EDGES OF net USING (false)",
            "ALTER TABLE net ENABLE ROW LEVEL SECURITY",
        ] {
            create_table(&s, sql);
        }
        let body = br#"{"items":[{"label":"a"},{"label":"b","links":{"nodes":[{"id":1}]}},{"label":"c"}]}"#;
        crate::runtime::mvcc::set_current_auth_identity("clerk".into(), crate::auth::Role::Write);
        let ans = s.handle_bulk_create("net", body.to_vec(), RedDBServer::handle_create_node);
        crate::runtime::mvcc::clear_current_auth_identity();
        assert!(ans.status >= 400 && resp_text(&ans).contains("bulk item 1 failed"));
        let store = s.runtime.db().store();
        assert_eq!(store.get_collection("net").unwrap().count(), 1);
    }

    fn patch_key(s: &RedDBServer, field: usize, value: usize) -> HttpResponse {
        let body =
            format!(r#"{{"operations":[{{"op":"set","path":"/f{field}","value":{value}}}]}}"#);
        s.handle_patch_kv("keys", "a", body.into_bytes())
    }

    fn servers_with_keys(test: impl Fn(&RedDBServer)) {
        let dir = tempfile::tempdir().unwrap();
        let disk = RedDBOptions::persistent(dir.path().join("data.rdb"));
        for (opts, versioned) in [
            (RedDBOptions::in_memory(), false),
            (RedDBOptions::in_memory(), true),
            (disk, false),
        ] {
            let s = RedDBServer::new(RedDBRuntime::with_options(opts).unwrap());
            s.runtime.exec("CREATE KV keys");
            if versioned {
                enable_versioning(&s, "keys");
            }
            test(&s);
        }
    }

    #[test]
    fn a_patch_of_a_key_keeps_its_tags_and_the_end_of_its_lifetime() {
        servers_with_keys(|s| {
            s.runtime
                .exec(r#"KV PUT keys.a = {"f0": 0, "x": 1} EXPIRE 60000 ms TAGS [red, blue]"#);
            let kept = || {
                let mut tags = KvAtomicOps::new(&s.runtime).tags_for_key("keys", "a");
                tags.sort();
                let (_, id) = s.entity_use_cases().get_kv("keys", "a").unwrap().unwrap();
                let meta = s.runtime.db().store().get_metadata("keys", id).unwrap();
                (tags, meta.get("_expires_at").cloned().unwrap())
            };
            let before = kept();
            assert_eq!(before.0, ["blue", "red"]);
            std::thread::sleep(std::time::Duration::from_millis(5));
            let field = |name: &str| {
                kv_response(s, "keys", "a")
                    .get("value")
                    .and_then(|v| jf64(v, name))
            };
            for value in 1..=2 {
                assert_eq!(patch_key(s, 0, value).status, 200);
                assert_eq!(kept(), before);
                assert_eq!(field("f0"), Some(value as f64));
                assert_eq!(field("x"), Some(1.0));
            }
            let tried = r#"{"dry_run":true,"operations":[{"op":"set","path":"/f0","value":9}]}"#;
            assert_eq!(patch_kv_status(s, "keys", "a", tried), 200);
            assert_eq!(kept(), before);
            assert_eq!(field("f0"), Some(2.0));
            exec_sql(s, "KV PUT keys.b = [1, 2]");
            let read = kv_response(s, "keys", "b");
            let change = r#"{"operations":[{"op":"set","path":"/f0","value":9}]}"#;
            assert_eq!(patch_kv_status(s, "keys", "b", change), 400);
            assert_eq!(kv_response(s, "keys", "b"), read);
            assert_eq!(patch_kv_status(s, "keys", "none", "{}"), 404);
        });
    }

    #[test]
    fn many_patches_of_one_key_at_once_are_all_there() {
        const CLIENTS: usize = 8;
        servers_with_keys(|s| {
            s.runtime.exec(r#"KV PUT keys.a = {"start": 0}"#);
            let mut wrong = Vec::new();
            for value in 1..=25 {
                let start = std::sync::Barrier::new(CLIENTS);
                let answers: Vec<u16> = std::thread::scope(|scope| {
                    let threads: Vec<_> = (0..CLIENTS)
                        .map(|f| {
                            let start = &start;
                            scope.spawn(move || {
                                start.wait();
                                patch_key(s, f, value).status
                            })
                        })
                        .collect();
                    threads.into_iter().map(|t| t.join().unwrap()).collect()
                });
                if answers.iter().any(|&st| st != 200) {
                    wrong.push(format!("round {value}: answers {answers:?}"));
                }
                let val = kv_response(s, "keys", "a").get("value").cloned().unwrap();
                for f in 0..CLIENTS {
                    let found = jf64(&val, &format!("f{f}"));
                    if found != Some(value as f64) {
                        wrong.push(format!("round {value}: f{f} is {found:?}"));
                    }
                }
            }
            assert!(wrong.is_empty());
        });
    }

    fn post_bulk_rows(s: &RedDBServer, col: &str, body: &str) -> HttpResponse {
        s.handle_bulk_create_rows_fast(col, body.as_bytes().to_vec())
    }

    fn bulk_status(s: &RedDBServer, col: &str, body: &str) -> u16 {
        post_bulk_rows(s, col, body).status
    }

    fn assert_bulk_embed_400(body: &str, needle: Option<&str>) {
        let s = make_server();
        create_table(&s, "CREATE TABLE docs (body TEXT)");
        let r = post_bulk_rows(&s, "docs", body);
        assert_eq!(r.status, 400);
        if let Some(needle) = needle {
            assert!(resp_text(&r).contains(needle));
        }
    }

    #[test]
    fn bulk_create_rows_legacy_path_unchanged() {
        let s = make_server();
        create_table(&s, "CREATE TABLE articles (id INTEGER, title TEXT)");
        let body = r#"{"items":[{"fields":{"id":1,"title":"hello"}},{"fields":{"id":2,"title":"world"}}]}"#;
        let r = post_bulk_rows(&s, "articles", body);
        assert_eq!(r.status, 200);
        let parsed = resp_json(&r);
        assert_eq!(jf64(&parsed, "count"), Some(2.0));
        assert!(parsed.get("embedded_count").is_none());
    }

    #[test]
    fn the_bodies_of_the_client_libraries_are_accepted() {
        let s = make_server();
        let read = |sql: &str| {
            let r = s.handle_query(format!(r#"{{"query":"{sql}"}}"#).into_bytes());
            assert_eq!(r.status, 200);
            resp_text(&r)
        };
        read("CREATE TABLE declared (id INTEGER, v TEXT)");
        for table in ["declared", "made_by_insert"] {
            let one = s.handle_create_row(table, br#"{"id":1,"v":"one"}"#.to_vec());
            assert_eq!(one.status, 200);
            for (first, body) in [
                (2, r#"{"rows":[{"id":2,"v":"x"},{"id":3,"v":"x"}]}"#),
                (
                    4,
                    r#"{"rows":[{"fields":{"id":4,"v":"x"}},{"fields":{"id":5,"v":"x"}}]}"#,
                ),
            ] {
                let many = post_bulk_rows(&s, table, body);
                assert_eq!(many.status, 200);
                let parsed = resp_json(&many);
                assert_eq!(
                    parsed
                        .get("ids")
                        .and_then(JsonValue::as_array)
                        .map(|ids| ids.len()),
                    Some(2)
                );
                assert_eq!(jf64(&parsed, "affected"), Some(2.0));
                assert_eq!(parsed.get("rids"), parsed.get("ids"));
                let q = format!("SELECT v FROM {table} WHERE id >= {first} AND v = 'x'");
                assert!(read(&q).contains(r#""v":"x""#));
            }
            assert!(read(&format!("SELECT COUNT(*) AS n FROM {table}")).contains(r#""n":5"#));
        }
        assert_eq!(bulk_status(&s, "declared", r#"{"rows":[]}"#), 400);
        assert_eq!(
            bulk_status(&s, "declared", r#"{"rows":[{"id":9,"v":"y"},7]}"#),
            400
        );
        assert!(read("SELECT COUNT(*) AS n FROM declared").contains(r#""n":5"#));
    }

    #[test]
    fn bulk_rows_with_embed_missing_provider_returns_400() {
        let b = r#"{"items":[{"fields":{"body":"hello"}}],"auto_embed":{"fields":["body"]}}"#;
        assert_bulk_embed_400(b, Some("provider"));
    }

    #[test]
    fn bulk_rows_with_embed_missing_fields_returns_400() {
        let b = r#"{"items":[{"fields":{"body":"hello"}}],"auto_embed":{"provider":"openai"}}"#;
        assert_bulk_embed_400(b, Some("fields"));
    }

    #[test]
    fn bulk_rows_with_embed_empty_fields_returns_400() {
        let b = r#"{"items":[{"fields":{"body":"hello"}}],"auto_embed":{"provider":"openai","fields":[]}}"#;
        assert_bulk_embed_400(b, Some("fields"));
    }

    #[test]
    fn bulk_rows_with_embed_invalid_provider_returns_400() {
        let b = r#"{"items":[{"fields":{"body":"hello"}}],"auto_embed":{"provider":"not-a-real-provider","fields":["body"]}}"#;
        assert_bulk_embed_400(b, None);
    }

    #[test]
    fn bulk_rows_empty_items_returns_400() {
        assert_eq!(bulk_status(&make_server(), "any", r#"{"items":[]}"#), 400);
    }

    #[test]
    fn bulk_rows_missing_items_returns_400() {
        assert_eq!(bulk_status(&make_server(), "any", r#"{"other":[]}"#), 400);
    }

    fn post_batch(s: &RedDBServer, col: &str, body: &str, key: Option<&str>) -> HttpResponse {
        s.handle_batch_insert(col, body.as_bytes().to_vec(), key)
    }

    fn create_table(s: &RedDBServer, ddl: &str) {
        let r = s.handle_query(format!(r#"{{"query":"{ddl}"}}"#).into_bytes());
        assert_eq!(r.status, 200);
    }

    #[test]
    fn batch_insert_happy_path_returns_200_with_count() {
        let s = make_server();
        create_table(&s, "CREATE TABLE events (id INTEGER, name TEXT)");
        let b = r#"[{"fields":{"id":1,"name":"a"}},{"fields":{"id":2,"name":"b"}},{"fields":{"id":3,"name":"c"}}]"#;
        let r = post_batch(&s, "events", b, None);
        assert_eq!(r.status, 200);
        assert_eq!(jf64(&resp_json(&r), "count"), Some(3.0));
    }

    #[test]
    fn batch_insert_oversize_returns_413_before_storage() {
        let s = make_server();
        create_table(&s, "CREATE TABLE events (id INTEGER, name TEXT)");
        let mut body = String::from("[");
        for i in 0..=10_000 {
            if i > 0 {
                body.push(',');
            }
            body.push_str(&format!("{{\"fields\":{{\"id\":{i},\"name\":\"x\"}}}}"));
        }
        body.push(']');
        let r = post_batch(&s, "events", &body, None);
        assert_eq!(r.status, 413);
        let t = resp_text(&r);
        assert!(t.contains("BatchTooLarge") && t.contains("\"code\":\"BatchTooLarge\""));
        assert!(!scan_text(&s, "events").contains("\"id\":1"));
    }

    #[test]
    fn batch_insert_row_failure_rolls_back_whole_batch() {
        let s = make_server();
        create_table(&s, "CREATE TABLE events (id INTEGER, name TEXT)");
        let b = r#"[{"fields":{"id":1,"name":"a"}},{"not_fields":{"id":2}},{"fields":{"id":3,"name":"c"}}]"#;
        let r = post_batch(&s, "events", b, None);
        assert_eq!(r.status, 400);
        let t = resp_text(&r);
        assert!(t.contains("\"row_index\":1") && t.contains("RowParseFailure"));
        assert!(!scan_text(&s, "events").contains("\"id\":1"));
    }

    #[test]
    fn batch_insert_idempotency_key_replays_committed_result() {
        let s = make_server();
        create_table(&s, "CREATE TABLE events (id INTEGER, name TEXT)");
        let r1 = post_batch(
            &s,
            "events",
            r#"[{"fields":{"id":1,"name":"first"}}]"#,
            Some("replay-token-1"),
        );
        let r2 = post_batch(
            &s,
            "events",
            r#"[{"fields":{"id":2,"name":"second"}}]"#,
            Some("replay-token-1"),
        );
        assert_eq!((r1.status, r2.status), (200, 200));
        assert_eq!(resp_text(&r2), resp_text(&r1));
        let scan = s.handle_scan("events", &BTreeMap::new());
        assert_eq!(scan.status, 200);
        assert_eq!(jf64(&resp_json(&scan), "total"), Some(1.0));
        let stored = s.runtime.scan_collection("events", None, 2).unwrap();
        assert_eq!(stored.items.len(), 1);
        let row = stored.items[0].data.as_row().unwrap();
        assert_eq!(row.get_field("id"), Some(&Value::Integer(1)));
        assert_eq!(row.get_field("name"), Some(&Value::text("first")));
    }

    #[test]
    fn failed_atomic_receipt_commit_leaves_no_rows_or_false_replay() {
        use std::sync::atomic::Ordering;
        let s = make_server();
        create_table(&s, "CREATE TABLE receipt_failure (id INTEGER, name TEXT)");
        let store = s.runtime().db().store();
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        let b = r#"[{"fields":{"id":1,"name":"first-attempt"}}]"#;
        let k = Some("atomic-failure-token");
        assert_eq!(post_batch(&s, "receipt_failure", b, k).status, 400);
        assert!(!scan_text(&s, "receipt_failure").contains("first-attempt"));
        assert_eq!(post_batch(&s, "receipt_failure", b, k).status, 200);
        let after = scan_text(&s, "receipt_failure");
        assert!(after.contains("first-attempt") && after.contains("\"total\":1"));
    }

    #[test]
    fn batch_insert_schema_validation_rejects_unknown_field() {
        use crate::runtime::analytics_schema_registry as reg;
        let s = make_server();
        create_table(&s, "CREATE TABLE events (event_name TEXT, payload TEXT)");
        let schema =
            r#"{"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}"#;
        reg::register(s.runtime().db().store().as_ref(), "click", schema).unwrap();
        let b = r#"[{"fields":{"event_name":"click","payload":"{\"url\":\"/a\"}"}},{"fields":{"event_name":"click","payload":"{\"url\":\"/b\",\"extra\":1}"}}]"#;
        let r = post_batch(&s, "events", b, None);
        assert_eq!(r.status, 400);
        let t = resp_text(&r);
        assert!(t.contains("RowSchemaRejected") && t.contains("\"row_index\":1"));
        assert!(!scan_text(&s, "events").contains("\"url\":\"/a\""));
    }

    fn text(r: &HttpResponse) -> String {
        resp_text(r).replace(['\\', ' '], "")
    }

    fn server_with(setup: &[&str]) -> (RedDBServer, u64) {
        let s = make_server();
        for sql in setup {
            exec_sql(&s, sql);
        }
        let page = s.runtime.scan_collection("t", None, 10).unwrap();
        (s, page.items.first().unwrap().logical_id().raw())
    }

    fn read_all(s: &RedDBServer) -> String {
        text(&s.handle_query(br#"{"query":"SELECT * FROM t"}"#.to_vec()))
    }

    fn entity(s: &RedDBServer, id: u64) -> UnifiedEntity {
        s.runtime
            .get_collection_entity("t", EntityId::new(id))
            .unwrap()
            .unwrap()
    }

    fn has_lifetime(s: &RedDBServer, id: u64) -> bool {
        let store = s.runtime.db().store();
        let meta = store
            .get_metadata("t", entity(s, id).id)
            .unwrap_or_default();
        ["_ttl", "_ttl_ms", "_expires_at"]
            .into_iter()
            .filter_map(|k| meta.get(k))
            .any(|v| !matches!(v, MetadataValue::Null))
    }

    const LIFETIME_FIELDS: &str = r#"{"id":1,"ttl":3,"ttl_ms":4,"expires_at":5,"_ttl":6,"_ttl_ms":7,"_expires_at":8,"note":"a"}"#;

    #[test]
    fn a_document_comes_back_as_it_was_read() {
        let insert = format!("INSERT INTO t DOCUMENT VALUES ({LIFETIME_FIELDS})");
        for (change, expected) in [
            (LIFETIME_FIELDS, r#""ttl":3"#),
            (&LIFETIME_FIELDS.replace('3', "33"), r#""ttl":33"#),
            (r#"{"note":"b","ttl":"gold"}"#, r#""ttl":"gold""#),
            (r#"{"body":{"ttl":"gold"}}"#, r#""ttl":"gold""#),
            (r#"{"fields":{"ttl":"gold"}}"#, r#""ttl":"gold""#),
        ] {
            let (s, id) = server_with(&["CREATE DOCUMENT t", &insert]);
            assert_eq!(patch_t(&s, id, change).status, 200);
            assert!(!has_lifetime(&s, id));
            let read = read_all(&s);
            for field in [expected, r#""expires_at":5"#, r#""_ttl_ms":7"#] {
                assert!(read.contains(field));
            }
        }
    }

    #[test]
    fn a_patch_sets_the_lifetime_of_a_document() {
        let insert = format!("INSERT INTO t DOCUMENT VALUES ({LIFETIME_FIELDS})");
        for (change, kept) in [
            (r#"{"ttl":"30m"}"#, 3),
            (r#"{"fields":{"ttl":9},"ttl":"30m"}"#, 9),
            (r#"{"body":{"ttl":9},"ttl_ms":60000}"#, 9),
        ] {
            let (s, id) = server_with(&["CREATE DOCUMENT t", &insert]);
            for _ in 0..2 {
                assert_eq!(patch_t(&s, id, change).status, 200);
                assert!(has_lifetime(&s, id));
            }
            assert!(read_all(&s).contains(&format!(r#""ttl":{kept}"#)));
        }
    }

    #[test]
    fn a_value_that_is_no_lifetime_is_refused_with_the_way_to_store_it() {
        let (s, id) = server_with(&[
            "CREATE DOCUMENT t",
            r#"INSERT INTO t DOCUMENT VALUES ({"id":1,"note":"a"})"#,
        ]);
        for (change, reason) in [
            (r#"{"note":"b","ttl":"gold"}"#, "inside'body'"),
            (
                r#"{"operations":[{"op":"set","path":"/body/note","value":"c"}],"x":1}"#,
                "'x'",
            ),
        ] {
            let r = patch_t(&s, id, change);
            assert_eq!(r.status, 400);
            assert!(text(&r).contains(reason));
            assert!(read_all(&s).contains(r#""note":"a""#));
        }
        assert_eq!(patch_t(&s, id, r#"{"body":{"ttl":"gold"}}"#).status, 200);
        assert!(read_all(&s).contains(r#""ttl":"gold""#));
        assert!(!has_lifetime(&s, id));
    }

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
            let (s, id) = server_with(setup);
            let before = entity(&s, id).data;
            let patch = |c: &str| {
                let r = patch_t(&s, id, c);
                (r.status, text(&r))
            };
            let (st, m) = patch(r#"{"a":2,"b":3}"#);
            assert_eq!(st, 400);
            assert!(m.contains("'a','b'") && m.contains("'fields'") && !m.contains("wholeanswer"));
            let (st, m) = patch(r#"{"rid":1,"a":2,"ttl":"30m"}"#);
            assert_eq!(st, 400);
            assert!(m.contains("wholeanswer"));
            assert!(entity(&s, id).data == before);
            assert!(!has_lifetime(&s, id));
            assert_eq!(patch(r#"{"ttl":"30m"}"#).0, 200);
            assert!(has_lifetime(&s, id));
        }
    }

    #[test]
    fn a_patch_of_an_edge_with_unknown_names_is_refused() {
        let (s, _) = server_with(&[
            "CREATE GRAPH t",
            "INSERT INTO t NODE (label, node_type) VALUES ('x', 'N')",
            "INSERT INTO t NODE (label, node_type) VALUES ('y', 'N')",
            "INSERT INTO t EDGE (from, to, label, a) VALUES ('x', 'y', 'E', 1)",
        ]);
        let page = s.runtime.scan_collection("t", None, 10).unwrap();
        let edge = page
            .items
            .iter()
            .find(|i| matches!(i.data, EntityData::Edge(_)))
            .unwrap();
        let id = edge.logical_id().raw();
        let r = patch_t(&s, id, r#"{"a":2}"#);
        assert_eq!(r.status, 400);
        assert!(text(&r).contains("'a'"));
        assert_eq!(patch_t(&s, id, r#"{"fields":{"a":2}}"#).status, 200);
    }

    #[test]
    fn a_new_document_gets_the_lifetime_that_stands_beside_it() {
        let s = make_server();
        exec_sql(&s, "CREATE DOCUMENT t");
        let post = |b: &str| s.handle_create_document("t", b.as_bytes().to_vec()).status;
        for b in [
            r#"{"body":{"id":1},"title":"x"}"#,
            r#"{"body":{"id":1},"ttl":"gold"}"#,
        ] {
            assert_eq!(post(b), 400);
        }
        assert_eq!(post(r#"{"body":{"id":1},"ttl":"30m"}"#), 200);
        let page = s.runtime.scan_collection("t", None, 10).unwrap();
        assert_eq!(page.items.len(), 1);
        let first = page.items[0].logical_id().raw();
        assert!(has_lifetime(&s, first));
        assert_eq!(post(r#"{"id":2,"ttl":3,"title":"x"}"#), 200);
        let page = s.runtime.scan_collection("t", None, 10).unwrap();
        let second = page
            .items
            .iter()
            .map(|i| i.logical_id().raw())
            .find(|&id| id != first)
            .unwrap();
        assert!(!has_lifetime(&s, second));
        assert!(read_all(&s).contains(r#""ttl":3"#));
        let put = |b: &str| {
            s.handle_replace_document("t", second, b.as_bytes().to_vec())
                .status
        };
        assert_eq!(put(r#"{"body":{"id":3},"title":"x"}"#), 400);
        assert_eq!(put(r#"{"body":{"id":3},"ttl":"30m"}"#), 200);
        assert!(has_lifetime(&s, second));
    }

    #[test]
    fn a_key_gets_the_lifetime_that_stands_beside_its_value() {
        let s = make_server();
        assert_eq!(put_kv_status(&s, "keys", "a", r#"{"value":0}"#), 201);
        assert_eq!(
            put_kv_status(&s, "keys", "a", r#"{"value":1,"note":2}"#),
            400
        );
        assert_eq!(
            put_kv_status(&s, "keys", "a", r#"{"value":1,"ttl":"gold"}"#),
            400
        );
        assert_eq!(kv_f64(&s, "keys", "a"), Some(0.0));
        assert_eq!(
            put_kv_status(&s, "keys", "a", r#"{"value":{"f":1},"ttl":"30m"}"#),
            200
        );
        assert_eq!(get_kv_status(&s, "keys", "a"), 200);
        for change in [r#"{"f":2}"#, r#"{"ttl":"30m"}"#] {
            assert_eq!(patch_kv_status(&s, "keys", "a", change), 400);
        }
        assert_eq!(
            put_kv_status(&s, "keys", "a", r#"{"value":1,"ttl_ms":1}"#),
            200
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(get_kv_status(&s, "keys", "a"), 404);
    }

    #[test]
    fn a_declared_column_can_have_the_name_of_a_lifetime() {
        for (cols, is_col) in [("id INT", false), ("id INT, _ttl INT", true)] {
            let ddl = format!("CREATE TABLE t ({cols})");
            let (s, id) = server_with(&[&ddl, "INSERT INTO t (id, _ttl) VALUES (1, 1000)"]);
            assert_eq!(has_lifetime(&s, id), !is_col);
            exec_sql(&s, "UPDATE t SET _ttl = 2000 WHERE id = 1");
            assert_eq!(has_lifetime(&s, id), !is_col);
            let read = exec_sql(&s, "SELECT id FROM t WHERE _ttl = 2000");
            if is_col {
                assert_eq!(read.result.records.len(), 1);
            }
        }
    }
}
