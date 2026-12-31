use super::*;
use crate::application::bulk_graph::{self, GraphKind};
use std::collections::BTreeSet;

pub(crate) fn analytics_job_json(job: &crate::PhysicalAnalyticsJob) -> JsonValue {
    crate::presentation::admin_json::analytics_job_json(job)
}

pub(crate) fn create_row_reply(
    runtime: &GrpcRuntime,
    request: JsonCreateRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    let input =
        crate::application::entity_payload::parse_client_row_input(request.collection, &payload)
            .map_err(entity_error_to_status)?;
    runtime
        .entity_use_cases()
        .create_row(input)
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn create_row_typed_reply(
    runtime: &GrpcRuntime,
    request: TypedCreateRowRequest,
) -> Result<EntityReply, Status> {
    if request.collection.trim().is_empty() {
        return Err(Status::invalid_argument("collection cannot be empty"));
    }
    let mut names = BTreeSet::new();
    let mut fields = Vec::with_capacity(request.fields.len());
    for field in request.fields {
        if field.name.trim().is_empty() {
            return Err(Status::invalid_argument("field name cannot be empty"));
        }
        if !names.insert(field.name.clone()) {
            return Err(Status::invalid_argument(format!(
                "duplicate field '{}'",
                field.name
            )));
        }
        let value = field.value.ok_or_else(|| {
            Status::invalid_argument(format!("field '{}' is missing a value", field.name))
        })?;
        fields.push((
            field.name,
            Value::from(grpc_query_value_to_param_value(value)?),
        ));
    }
    runtime
        .entity_use_cases()
        .create_row(CreateRowInput {
            collection: request.collection,
            fields,
            ..Default::default()
        })
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn create_node_reply(
    runtime: &GrpcRuntime,
    request: JsonCreateRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    let input =
        crate::application::entity_payload::parse_create_node_input(request.collection, &payload)
            .map_err(entity_error_to_status)?;
    runtime
        .entity_use_cases()
        .create_node(input)
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn create_edge_reply(
    runtime: &GrpcRuntime,
    request: JsonCreateRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    let input =
        crate::application::entity_payload::parse_create_edge_input(request.collection, &payload)
            .map_err(entity_error_to_status)?;
    runtime
        .entity_use_cases()
        .create_edge(input)
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn create_vector_reply(
    runtime: &GrpcRuntime,
    request: JsonCreateRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    let input =
        crate::application::entity_payload::parse_create_vector_input(request.collection, &payload)
            .map_err(entity_error_to_status)?;
    runtime
        .entity_use_cases()
        .create_vector(input)
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn create_document_reply(
    runtime: &GrpcRuntime,
    request: JsonCreateRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    let (body, metadata) = crate::application::patch_payload::new_document(&payload)
        .map_err(entity_error_to_status)?;
    runtime
        .entity_use_cases()
        .create_document(crate::application::CreateDocumentInput {
            collection: request.collection,
            body,
            metadata,
            ..Default::default()
        })
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn create_kv_reply(
    runtime: &GrpcRuntime,
    request: JsonCreateRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    let key = payload
        .get("key")
        .and_then(|v| v.as_str())
        .ok_or_else(|| Status::invalid_argument("field 'key' must be a string"))?
        .to_string();
    let value = crate::application::entity_payload::parse_kv_value(&payload)
        .map_err(entity_error_to_status)?;
    let tags = crate::application::entity_payload::json_string_array_field(&payload, "tags")
        .map_err(Status::invalid_argument)?;
    let ttl_ms =
        crate::application::patch_payload::lifetime_of_a_key(&payload, &["key", "value", "tags"])
            .map_err(entity_error_to_status)?;
    let ops = crate::runtime::impl_kv::KvAtomicOps::new(&runtime.runtime);
    runtime
        .runtime
        .check_write(crate::runtime::write_gate::WriteKind::Dml)
        .and_then(|()| runtime.runtime.check_direct_write())
        .map_err(entity_error_to_status)?;
    ops.set_with_tags(&request.collection, &key, value, ttl_ms, &tags, false)
        .map(|(_, id)| EntityReply {
            ok: true,
            id: id.raw(),
            entity_json: runtime
                .runtime
                .db()
                .store()
                .get(&request.collection, id)
                .as_ref()
                .map(entity_json_string)
                .unwrap_or_else(|| "{}".to_string()),
        })
        .map_err(entity_error_to_status)
}

pub(crate) fn bulk_create_rows_fast(
    runtime: &GrpcRuntime,
    request: JsonBulkCreateRequest,
) -> Result<BulkEntityReply, Status> {
    if request.payload_json.is_empty() {
        return Err(Status::invalid_argument("payload_json cannot be empty"));
    }
    let collection = request.collection;
    let mut rows = Vec::with_capacity(request.payload_json.len());
    for payload_json in request.payload_json {
        let payload = parse_json_payload(&payload_json)?;
        rows.push(
            crate::application::entity_payload::parse_client_row_input(
                collection.clone(),
                &payload,
            )
            .map_err(entity_error_to_status)?,
        );
    }
    let outputs = runtime
        .entity_use_cases()
        .create_rows_batch(crate::application::CreateRowsBatchInput {
            collection,
            rows,
            suppress_events: false,
        })
        .map_err(entity_error_to_status)?;
    let items: Vec<_> = outputs
        .iter()
        .map(|output| EntityReply {
            ok: true,
            id: output.id.raw(),
            entity_json: String::new(),
        })
        .collect();
    Ok(BulkEntityReply {
        ok: true,
        count: items.len() as u64,
        items,
    })
}

pub(crate) fn bulk_create_graph_reply(
    runtime: &GrpcRuntime,
    request: JsonBulkCreateRequest,
    kind: GraphKind,
) -> Result<BulkEntityReply, Status> {
    if request.payload_json.is_empty() {
        return Err(Status::invalid_argument("payload_json cannot be empty"));
    }
    let inputs = request.payload_json.into_iter().map(|payload| {
        kind.parse(&request.collection, &parse_json_payload(&payload)?)
            .map_err(entity_error_to_status)
    });
    let items = bulk_graph::create(
        &runtime.runtime,
        inputs,
        None,
        entity_error_to_status,
        entity_reply_from_output,
    )
    .map_err(entity_error_to_status)?
    .map_err(|(_, status)| status)?;
    Ok(BulkEntityReply {
        ok: true,
        count: items.len() as u64,
        items,
    })
}

pub(crate) fn bulk_create_reply(
    runtime: &GrpcRuntime,
    request: JsonBulkCreateRequest,
    handler: fn(&GrpcRuntime, JsonCreateRequest) -> Result<EntityReply, Status>,
) -> Result<BulkEntityReply, Status> {
    if request.payload_json.is_empty() {
        return Err(Status::invalid_argument("payload_json cannot be empty"));
    }
    let create = |payload_json| {
        handler(
            runtime,
            JsonCreateRequest {
                collection: request.collection.clone(),
                payload_json,
            },
        )
    };
    let items: Vec<EntityReply> = runtime
        .runtime
        .store_whole_entity_list(request.payload_json.len(), || {
            request.payload_json.into_iter().map(create).collect()
        })
        .map_err(entity_error_to_status)??;
    Ok(BulkEntityReply {
        ok: true,
        count: items.len() as u64,
        items,
    })
}

pub(crate) fn patch_entity_reply(
    runtime: &GrpcRuntime,
    request: UpdateEntityRequest,
) -> Result<EntityReply, Status> {
    let payload = parse_json_payload(&request.payload_json)?;
    runtime
        .entity_use_cases()
        .patch(PatchEntityInput {
            collection: request.collection,
            id: EntityId::new(request.id),
            payload,
            operations: Vec::new(),
        })
        .map(entity_reply_from_output)
        .map_err(entity_error_to_status)
}

pub(crate) fn entity_json_string(entity: &crate::storage::UnifiedEntity) -> String {
    crate::presentation::entity_json::compact_entity_json_string(entity)
}

pub(crate) fn entity_reply_from_output(output: CreateEntityOutput) -> EntityReply {
    EntityReply {
        ok: true,
        id: output.id.raw(),
        entity_json: output
            .entity
            .as_ref()
            .map(entity_json_string)
            .unwrap_or_else(|| "{}".to_string()),
    }
}

pub(crate) fn entity_error_to_status(err: crate::api::RedDBError) -> Status {
    match err {
        error @ crate::api::RedDBError::CommitUncertain { .. } => {
            Status::deadline_exceeded(error.to_string())
        }
        error @ crate::api::RedDBError::MovedRedirect(_) => {
            super::control_support::to_status(error)
        }
        crate::api::RedDBError::NotFound(msg) => Status::not_found(msg),
        crate::api::RedDBError::QuotaExceeded(msg) => Status::resource_exhausted(msg),
        crate::api::RedDBError::InvalidConfig(msg)
        | crate::api::RedDBError::FeatureNotEnabled(msg)
        | crate::api::RedDBError::ReadOnly(msg)
        | crate::api::RedDBError::InvalidOperation(msg)
        | crate::api::RedDBError::Catalog(msg)
        | crate::api::RedDBError::Query(msg) => Status::invalid_argument(msg),
        other => super::control_support::redacted_internal(other),
    }
}

pub(crate) fn parse_json_payload(payload_json: &str) -> Result<JsonValue, Status> {
    json_from_str::<JsonValue>(payload_json)
        .map_err(|err| Status::invalid_argument(format!("invalid payload_json: {err}")))
}

pub(crate) fn bulk_insert_binary(
    runtime: &GrpcRuntime,
    request: super::proto::BinaryBulkInsertRequest,
) -> Result<super::proto::BulkInsertReply, Status> {
    use reddb_types::Value;
    let collection = request.collection;
    let n = request.rows.len();
    if n == 0 {
        return Ok(super::proto::BulkInsertReply {
            ok: true,
            count: 0,
            first_id: 0,
        });
    }
    let num_fields = request.field_names.len();
    let field_names: Vec<String> = request.field_names;
    let mut rows = Vec::with_capacity(n);
    for row in request.rows {
        let mut fields: Vec<(String, Value)> = Vec::with_capacity(num_fields);
        for (i, bval) in row.values.into_iter().enumerate() {
            if i >= num_fields {
                break;
            }
            let value = match bval.kind {
                Some(super::proto::binary_value::Kind::TextValue(s)) => Value::text(s),
                Some(super::proto::binary_value::Kind::IntValue(n)) => Value::Integer(n),
                Some(super::proto::binary_value::Kind::FloatValue(f)) => Value::Float(f),
                Some(super::proto::binary_value::Kind::BoolValue(b)) => Value::Boolean(b),
                Some(super::proto::binary_value::Kind::BlobValue(b)) => Value::Blob(b),
                None => Value::Null,
            };
            fields.push((field_names[i].clone(), value));
        }
        rows.push(crate::application::CreateRowInput {
            collection: collection.clone(),
            fields,
            ..Default::default()
        });
    }
    let outputs = runtime
        .entity_use_cases()
        .create_rows_batch(crate::application::CreateRowsBatchInput {
            collection,
            rows,
            suppress_events: false,
        })
        .map_err(entity_error_to_status)?;
    let first_id = outputs.first().map(|output| output.id.raw()).unwrap_or(0);
    Ok(super::proto::BulkInsertReply {
        ok: true,
        count: outputs.len() as u64,
        first_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bulk_graph_http_and_grpc_keep_ordered_ids_and_entity_shapes() {
        let http_runtime = RedDBRuntime::mem();
        let grpc_runtime = RedDBRuntime::mem();
        for runtime in [&http_runtime, &grpc_runtime] {
            runtime.exec("CREATE GRAPH net");
        }
        let http = crate::server::RedDBServer::new(http_runtime);
        let grpc = RedDBGrpcServer::new(grpc_runtime).grpc_runtime();
        for (kind, payloads) in [
            (
                GraphKind::Node,
                [
                    r#"{"label":"Host","properties":{"name":"app"}}"#,
                    r#"{"label":"Host","fields":{"name":"db"}}"#,
                ],
            ),
            (
                GraphKind::Edge,
                [
                    r#"{"label":"connects","from":1,"to":2,"weight":0.5,"properties":{"name":"primary"}}"#,
                    r#"{"label":"connects","from":2,"to":1,"weight":0.25,"fields":{"name":"secondary"}}"#,
                ],
            ),
        ] {
            let body = format!(r#"{{"items":[{}]}}"#, payloads.join(","));
            let response = http.handle_bulk_graph("net", body.as_bytes(), kind);
            assert_eq!(response.status, 200);
            let reply: JsonValue = crate::json::from_slice(&response.body).expect("HTTP reply");
            let request = Request::new(JsonBulkCreateRequest {
                collection: "net".into(),
                payload_json: payloads.into_iter().map(str::to_owned).collect(),
            });
            let batch = match kind {
                GraphKind::Node => RedDb::bulk_create_nodes(&grpc, request).await,
                GraphKind::Edge => RedDb::bulk_create_edges(&grpc, request).await,
            }
            .expect("gRPC reply")
            .into_inner();
            assert!(batch.ok && batch.count == 2 && batch.items.len() == 2);
            assert_eq!(reply["ok"].as_bool(), Some(true));
            assert_eq!(reply["count"].as_u64(), Some(batch.count));
            let items = reply["items"].as_array().expect("HTTP items");
            assert_eq!(items.len(), batch.items.len());
            for ((item, entry), payload) in items.iter().zip(batch.items).zip(payloads) {
                let compact = parse_json_payload(&entry.entity_json).expect("gRPC entity");
                assert!(entry.ok && item["ok"].as_bool() == Some(true));
                assert_eq!(item["id"].as_u64(), Some(entry.id));
                assert_eq!(item["rid"], item["id"]);
                assert_eq!(compact["id"], item["id"]);
                let entity = &item["entity"];
                assert_eq!(entity["id"], item["id"]);
                let input = parse_json_payload(payload).expect("input");
                let properties = input.get("properties").unwrap_or(&input["fields"]);
                assert_eq!(entity["identity"]["label"], input["label"]);
                assert_eq!(&entity["data"]["properties"], properties);
                assert_eq!(entity["data"]["properties"], compact["properties"]);
                assert_eq!(entity["data"]["weight"], input["weight"]);
                assert_eq!(compact["weight"], input["weight"]);
            }
        }
    }

    #[tokio::test]
    async fn bulk_graph_malformed_middle_json_preserves_grpc_status_and_rolls_back() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE GRAPH net");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let request = Request::new(JsonBulkCreateRequest {
            collection: "net".into(),
            payload_json: vec![
                r#"{"label":"A"}"#.into(),
                "{".into(),
                r#"{"label":"B"}"#.into(),
            ],
        });
        let error = RedDb::bulk_create_nodes(&service, request)
            .await
            .expect_err("malformed JSON");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().starts_with("invalid payload_json:"));
        assert!(runtime.exec("SELECT * FROM net").result.records.is_empty());
    }
}
