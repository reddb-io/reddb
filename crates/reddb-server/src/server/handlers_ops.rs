use super::*;
use crate::application::ttl_payload::{format_ttl_ms, parse_collection_default_ttl_ms};
use reddb_rql::ast::{AlterTableQuery, CreateCollectionQuery, QueryExpr};

/// Collection lifecycle and index maintenance shared by the HTTP and gRPC
/// endpoints. Every entry point authorizes the caller the same way the
/// equivalent statement does.
impl RedDBRuntime {
    /// Create a collection with no declared model.
    pub(crate) fn create_untyped_collection(
        &self,
        name: &str,
        default_ttl_ms: Option<u64>,
    ) -> RedDBResult<()> {
        #[cfg(not(target_family = "wasm"))]
        if self.has_cluster_coordinator() {
            return Err(RedDBError::InvalidOperation(
                "this call can't be used in a cluster: it creates the collection on one server only. Use CREATE TABLE, with query() of the client or with POST /query".to_string(),
            ));
        }
        self.authorize_statement(&QueryExpr::CreateCollection(CreateCollectionQuery {
            name: name.to_string(),
            description: None,
            kind: String::new(),
            if_not_exists: false,
            vector_dimension: None,
            vector_metric: None,
            allowed_signers: Vec::new(),
        }))?;
        let _write = self.enter_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if crate::runtime::is_system_schema_name(name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        self.refuse_name_of_a_view(name)?;
        self.db()
            .store()
            .create_collection(name)
            .map_err(|error| RedDBError::InvalidOperation(format!("{error:?}")))?;
        if let Some(default_ttl_ms) = default_ttl_ms {
            self.db()
                .set_collection_default_ttl_ms(name, default_ttl_ms);
        }
        self.db()
            .persist_metadata()
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        self.publish_definition(name)
    }

    /// Run `DROP COLLECTION` for a collection of any model, so authorization,
    /// locking, auditing, protected names and dependent objects are handled by
    /// the statement itself.
    pub(crate) fn drop_named_collection(&self, name: &str) -> RedDBResult<()> {
        let quoted = name.replace('\\', "\\\\").replace('"', "\"\"");
        let statement = format!("DROP COLLECTION \"{quoted}\"");
        // The name is caller input. Run the statement only if it parses back to
        // a drop of exactly this collection.
        let parsed = reddb_rql::parser::parse(&statement)
            .map_err(|error| RedDBError::Query(error.to_string()))?;
        if !matches!(&parsed.query, QueryExpr::DropCollection(drop) if drop.name == name) {
            return Err(RedDBError::Query(
                "collection name cannot be used in DROP COLLECTION".to_string(),
            ));
        }
        self.execute_client_query(&statement)?;
        self.db().clear_collection_default_ttl_ms(name);
        self.db()
            .persist_metadata()
            .map_err(|error| RedDBError::Internal(error.to_string()))
    }

    /// Index maintenance alters the collection. Without a name it covers every
    /// collection, so the caller needs the privilege on all of them.
    /// The system collections exist in every database and nobody may alter
    /// them, so they do not decide that case.
    pub(crate) fn authorize_index_maintenance(&self, collection: Option<&str>) -> RedDBResult<()> {
        let collections = match collection {
            Some(collection) => vec![collection.to_string()],
            None => {
                let mut collections = self.db().collections();
                collections.retain(|name| !crate::runtime::is_system_schema_name(name));
                collections
            }
        };
        for name in collections {
            self.authorize_statement(&QueryExpr::AlterTable(AlterTableQuery {
                name,
                operations: Vec::new(),
            }))?;
        }
        Ok(())
    }

    /// Same as [`Self::authorize_index_maintenance`], for the collections that
    /// own an index called `index`.
    pub(crate) fn authorize_named_index_maintenance(&self, index: &str) -> RedDBResult<()> {
        for state in self.declared_indexes() {
            if state.name == index {
                self.authorize_index_maintenance(state.collection.as_deref())?;
            }
        }
        Ok(())
    }
}

impl RedDBServer {
    pub(crate) fn handle_export(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let Some(name) = payload.get("name").and_then(JsonValue::as_str) else {
            return json_error(400, "field 'name' must be a string");
        };
        if name.trim().is_empty() {
            return json_error(400, "field 'name' cannot be empty");
        }

        // TODO(cluster-5-sweep): explicit 400 disagrees with map_runtime_error
        // (Engine/Io/Internal → 500). Migrate after auditing wire contract.
        match self.native_use_cases().create_export(name.to_string()) {
            Ok(export) => json_response(
                200,
                crate::presentation::native_json::export_descriptor_json(&export),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_serverless_attach(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let required = match parse_serverless_readiness_requirements(&payload) {
            Ok(required) => required,
            Err(error) => return json_error(400, error),
        };
        if let Err(err) = self
            .native_use_cases()
            .validate_current_serverless_generation()
        {
            return json_error(503, err.to_string());
        }

        let readiness = self.native_use_cases().readiness();
        let (query_ready, write_ready, repair_ready) = (
            readiness.query_serverless,
            readiness.write_serverless,
            readiness.repair_serverless,
        );
        let health = self.native_use_cases().health();
        let authority = self.native_use_cases().physical_authority_status();
        let missing = crate::application::serverless_payload::missing_serverless_readiness(
            &required,
            query_ready,
            write_ready,
            repair_ready,
        );
        let payload = crate::presentation::serverless_json::serverless_attach_json(
            &required,
            &missing,
            query_ready,
            write_ready,
            repair_ready,
            serverless_readiness_summary_to_json(
                query_ready,
                write_ready,
                repair_ready,
                &health,
                &authority,
            ),
        );
        if required.is_empty() || missing.is_empty() {
            json_response(200, payload)
        } else {
            json_response(503, payload)
        }
    }

    pub(crate) fn handle_serverless_warmup(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let force = json_bool_field(&payload, "force").unwrap_or(false);
        let dry_run = json_bool_field(&payload, "dry_run").unwrap_or(false);
        let scopes = match parse_serverless_warmup_scopes(&payload) {
            Ok(scopes) => scopes,
            Err(error) => return json_error(400, error),
        };
        let readiness = self.native_use_cases().readiness();
        let health = self.native_use_cases().health();
        let authority = self.native_use_cases().physical_authority_status();
        let (query_ready, write_ready, repair_ready) = (
            readiness.query_serverless,
            readiness.write_serverless,
            readiness.repair_serverless,
        );
        let missing =
            crate::application::serverless_payload::missing_serverless_warmup_preconditions(
                dry_run,
                query_ready,
                write_ready,
                repair_ready,
            );
        if !missing.is_empty() {
            let mut object = Map::new();
            object.insert("ready".to_string(), JsonValue::Bool(false));
            object.insert("query_ready".to_string(), JsonValue::Bool(query_ready));
            object.insert("write_ready".to_string(), JsonValue::Bool(write_ready));
            object.insert("repair_ready".to_string(), JsonValue::Bool(repair_ready));
            object.insert(
                "required".to_string(),
                JsonValue::Array(if dry_run {
                    vec![JsonValue::String("query".to_string())]
                } else {
                    vec![
                        JsonValue::String("query".to_string()),
                        JsonValue::String("write".to_string()),
                        JsonValue::String("repair".to_string()),
                    ]
                }),
            );
            object.insert(
                "missing".to_string(),
                JsonValue::Array(missing.iter().cloned().map(JsonValue::String).collect()),
            );
            // `missing` comes from the request — the joined string
            // can carry user-controlled bytes. Route through the
            // JSON-boundary guard. ADR 0010 §3 / #178.
            let error_msg = format!("warmup precondition not met: {}", missing.join(", "));
            object.insert(
                "error".to_string(),
                crate::json_field::SerializedJsonField::tainted(&error_msg),
            );
            object.insert(
                "readiness".to_string(),
                serverless_readiness_summary_to_json(
                    query_ready,
                    write_ready,
                    repair_ready,
                    &health,
                    &authority,
                ),
            );
            return json_response(503, JsonValue::Object(object));
        }
        if let Err(err) = self
            .native_use_cases()
            .validate_current_serverless_generation()
        {
            return json_error(503, err.to_string());
        }

        let plan = self.admin_use_cases().build_serverless_warmup_plan(
            &self.runtime.index_statuses(),
            &self.runtime.graph_projection_statuses(),
            &self.runtime.analytics_job_statuses(),
            force,
            scopes.contains(&ServerlessWarmupScope::Indexes),
            scopes.contains(&ServerlessWarmupScope::GraphProjections),
            scopes.contains(&ServerlessWarmupScope::AnalyticsJobs),
            scopes.contains(&ServerlessWarmupScope::NativeArtifacts),
        );
        let mut ready_indexes: Vec<JsonValue> = Vec::new();
        let mut failed_indexes: Vec<JsonValue> = Vec::new();
        let mut ready_graph: Vec<JsonValue> = Vec::new();
        let mut failed_graph: Vec<JsonValue> = Vec::new();
        let mut ready_jobs: Vec<JsonValue> = Vec::new();
        let mut failed_jobs: Vec<JsonValue> = Vec::new();
        let mut native_artifacts = None;
        let mut failed_reasons = Vec::new();

        if !dry_run {
            for name in &plan.indexes {
                match self.admin_use_cases().warmup_index(name) {
                    Ok(index) => {
                        ready_indexes.push(crate::presentation::admin_json::index_json(&index))
                    }
                    Err(err) => {
                        let mut failure = Map::new();
                        failure.insert("kind".to_string(), JsonValue::String("index".to_string()));
                        failure.insert("name".to_string(), JsonValue::String(name.clone()));
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        failed_indexes.push(JsonValue::Object(failure.clone()));
                        failed_reasons.push(failure);
                    }
                }
            }

            for name in &plan.graph_projections {
                if let Err(err) = self
                    .admin_use_cases()
                    .mark_graph_projection_materializing(name)
                {
                    let mut failure = Map::new();
                    failure.insert(
                        "kind".to_string(),
                        JsonValue::String("graph_projection".to_string()),
                    );
                    failure.insert("name".to_string(), JsonValue::String(name.clone()));
                    failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                    failed_graph.push(JsonValue::Object(failure.clone()));
                    failed_reasons.push(failure);
                    continue;
                }

                match self.admin_use_cases().materialize_graph_projection(name) {
                    Ok(projection) => ready_graph.push(
                        crate::presentation::admin_json::graph_projection_json(&projection),
                    ),
                    Err(err) => {
                        let _ = self.admin_use_cases().fail_graph_projection(name);
                        let mut failure = Map::new();
                        failure.insert(
                            "kind".to_string(),
                            JsonValue::String("graph_projection".to_string()),
                        );
                        failure.insert("name".to_string(), JsonValue::String(name.clone()));
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        failed_graph.push(JsonValue::Object(failure.clone()));
                        failed_reasons.push(failure);
                    }
                }
            }

            for job in &plan.analytics_jobs {
                let metadata = crate::application::graph_payload::analytics_metadata(vec![(
                    "source",
                    "serverless_warmup".to_string(),
                )]);
                match self.admin_use_cases().queue_analytics_job(
                    job.kind.clone(),
                    job.projection.clone(),
                    metadata,
                ) {
                    Ok(queued_job) => ready_jobs.push(
                        crate::presentation::admin_json::analytics_job_json(&queued_job),
                    ),
                    Err(err) => {
                        let mut failure = Map::new();
                        failure.insert(
                            "kind".to_string(),
                            JsonValue::String("analytics_job".to_string()),
                        );
                        failure.insert("id".to_string(), {
                            let mut id = job.kind.clone();
                            if let Some(projection) = &job.projection {
                                id.push(':');
                                id.push_str(projection);
                            }
                            JsonValue::String(id)
                        });
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        failed_jobs.push(JsonValue::Object(failure.clone()));
                        failed_reasons.push(failure);
                    }
                }
            }

            if plan.includes_native_artifacts {
                match self.native_use_cases().warmup_vector_artifacts() {
                    Ok(batch) => {
                        native_artifacts = Some(JsonValue::Object({
                            let mut object = Map::new();
                            object.insert(
                                "status".to_string(),
                                JsonValue::String("executed".to_string()),
                            );
                            object.insert(
                            "batch".to_string(),
                            crate::presentation::native_state_json::native_vector_artifact_batch_json(
                                &batch,
                            ),
                        );
                            object
                        }));
                    }
                    Err(err) => {
                        let mut failure = Map::new();
                        failure.insert(
                            "kind".to_string(),
                            JsonValue::String("native_artifacts".to_string()),
                        );
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        failed_reasons.push(failure);
                    }
                }
            }
        }

        if native_artifacts.is_none() && plan.includes_native_artifacts {
            let status = if dry_run { "not_executed" } else { "failed" };
            native_artifacts = Some(JsonValue::Object({
                let mut object = Map::new();
                object.insert("status".to_string(), JsonValue::String(status.to_string()));
                object.insert(
                    "error".to_string(),
                    JsonValue::String(if dry_run {
                        "dry_run".to_string()
                    } else {
                        "warmup failed".to_string()
                    }),
                );
                object
            }));
        }

        let mut object = Map::new();
        object.insert("dry_run".to_string(), JsonValue::Bool(dry_run));
        object.insert("force".to_string(), JsonValue::Bool(force));
        object.insert(
            "plan".to_string(),
            crate::presentation::serverless_json::serverless_warmup_plan_json(&plan),
        );
        object.insert(
            "results".to_string(),
            JsonValue::Object({
                let mut object = Map::new();
                object.insert("indexes_ready".to_string(), JsonValue::Array(ready_indexes));
                object.insert(
                    "indexes_failed".to_string(),
                    JsonValue::Array(failed_indexes),
                );
                object.insert(
                    "graph_projections_ready".to_string(),
                    JsonValue::Array(ready_graph),
                );
                object.insert(
                    "graph_projections_failed".to_string(),
                    JsonValue::Array(failed_graph),
                );
                object.insert(
                    "analytics_jobs_queued".to_string(),
                    JsonValue::Array(ready_jobs),
                );
                object.insert(
                    "analytics_jobs_failed".to_string(),
                    JsonValue::Array(failed_jobs),
                );
                object.insert(
                    "native_artifacts".to_string(),
                    native_artifacts.unwrap_or(JsonValue::Null),
                );
                object
            }),
        );
        object.insert(
            "readiness".to_string(),
            serverless_readiness_summary_to_json(
                query_ready,
                write_ready,
                repair_ready,
                &health,
                &authority,
            ),
        );
        object.insert("ok".to_string(), JsonValue::Bool(failed_reasons.is_empty()));
        if !failed_reasons.is_empty() {
            object.insert(
                "failures".to_string(),
                JsonValue::Array(failed_reasons.into_iter().map(JsonValue::Object).collect()),
            );
            json_response(200, JsonValue::Object(object))
        } else {
            json_response(200, JsonValue::Object(object))
        }
    }

    pub(crate) fn handle_serverless_reclaim(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body_allow_empty(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let dry_run = json_bool_field(&payload, "dry_run").unwrap_or(false);
        let operations = match parse_serverless_reclaim_operations(&payload) {
            Ok(operations) => operations,
            Err(error) => return json_error(400, error),
        };
        let readiness = self.native_use_cases().readiness();
        let health = self.native_use_cases().health();
        let authority = self.native_use_cases().physical_authority_status();
        let (query_ready, write_ready, repair_ready) = (
            readiness.query_serverless,
            readiness.write_serverless,
            readiness.repair_serverless,
        );
        if !dry_run && !operations.is_empty() && !repair_ready {
            let mut object = Map::new();
            object.insert("ready".to_string(), JsonValue::Bool(false));
            object.insert("query_ready".to_string(), JsonValue::Bool(query_ready));
            object.insert("write_ready".to_string(), JsonValue::Bool(write_ready));
            object.insert("repair_ready".to_string(), JsonValue::Bool(repair_ready));
            object.insert(
                "required".to_string(),
                JsonValue::Array(vec![JsonValue::String("repair".to_string())]),
            );
            object.insert(
                "missing".to_string(),
                JsonValue::Array(vec![JsonValue::String("repair".to_string())]),
            );
            object.insert(
                "error".to_string(),
                JsonValue::String("reclaim precondition not met: repair".to_string()),
            );
            object.insert(
                "readiness".to_string(),
                serverless_readiness_summary_to_json(
                    query_ready,
                    write_ready,
                    repair_ready,
                    &health,
                    &authority,
                ),
            );
            return json_response(503, JsonValue::Object(object));
        }

        let mut operations_executed = Vec::new();
        let mut failures = Vec::new();
        if !dry_run {
            for operation in &operations {
                match operation.as_str() {
                    "maintenance" => {
                        let mut result = Map::new();
                        result.insert(
                            "operation".to_string(),
                            JsonValue::String(operation.clone()),
                        );
                        match self.native_use_cases().run_maintenance() {
                            Ok(()) => {
                                result.insert("ok".to_string(), JsonValue::Bool(true));
                            }
                            Err(err) => {
                                result.insert("ok".to_string(), JsonValue::Bool(false));
                                result.insert(
                                    "error".to_string(),
                                    JsonValue::String(err.to_string()),
                                );
                                failures.push(format!("{operation}: {}", err));
                            }
                        }
                        operations_executed.push(JsonValue::Object(result));
                    }
                    "retention" => {
                        let mut result = Map::new();
                        result.insert(
                            "operation".to_string(),
                            JsonValue::String(operation.clone()),
                        );
                        match self.native_use_cases().apply_retention_policy() {
                            Ok(()) => {
                                result.insert("ok".to_string(), JsonValue::Bool(true));
                            }
                            Err(err) => {
                                result.insert("ok".to_string(), JsonValue::Bool(false));
                                result.insert(
                                    "error".to_string(),
                                    JsonValue::String(err.to_string()),
                                );
                                failures.push(format!("{operation}: {}", err));
                            }
                        }
                        operations_executed.push(JsonValue::Object(result));
                    }
                    "checkpoint" => {
                        let mut result = Map::new();
                        result.insert(
                            "operation".to_string(),
                            JsonValue::String(operation.clone()),
                        );
                        match self.native_use_cases().checkpoint() {
                            Ok(()) => {
                                result.insert("ok".to_string(), JsonValue::Bool(true));
                            }
                            Err(err) => {
                                result.insert("ok".to_string(), JsonValue::Bool(false));
                                result.insert(
                                    "error".to_string(),
                                    JsonValue::String(err.to_string()),
                                );
                                failures.push(format!("{operation}: {}", err));
                            }
                        }
                        operations_executed.push(JsonValue::Object(result));
                    }
                    _ => {}
                }
            }
        }

        let mut object = Map::new();
        object.insert("dry_run".to_string(), JsonValue::Bool(dry_run));
        object.insert(
            "operations".to_string(),
            JsonValue::Array(
                operations
                    .iter()
                    .map(|operation| JsonValue::String(operation.clone()))
                    .collect(),
            ),
        );
        object.insert(
            "results".to_string(),
            JsonValue::Object({
                let mut object = Map::new();
                if dry_run {
                    object.insert(
                        "status".to_string(),
                        JsonValue::String("not_executed".to_string()),
                    );
                } else {
                    object.insert(
                        "executed".to_string(),
                        JsonValue::Array(operations_executed),
                    );
                    object.insert(
                        "failure_count".to_string(),
                        JsonValue::Number(failures.len() as f64),
                    );
                }
                object
            }),
        );
        object.insert(
            "readiness".to_string(),
            serverless_readiness_summary_to_json(
                query_ready,
                write_ready,
                repair_ready,
                &health,
                &authority,
            ),
        );
        object.insert("ok".to_string(), JsonValue::Bool(failures.is_empty()));
        json_response(200, JsonValue::Object(object))
    }

    pub(crate) fn handle_rebuild_indexes(
        &self,
        body: Vec<u8>,
        path_collection: Option<&str>,
    ) -> HttpResponse {
        let body_collection = if body.iter().any(|byte| !byte.is_ascii_whitespace()) {
            match parse_json_body(&body) {
                Ok(payload) => payload
                    .get("collection")
                    .and_then(JsonValue::as_str)
                    .map(|value| value.to_string()),
                Err(response) => return response,
            }
        } else {
            None
        };

        let collection = path_collection
            .map(|value| value.to_string())
            .or(body_collection);

        if let Err(err) = self
            .runtime
            .authorize_index_maintenance(collection.as_deref())
        {
            let (status, message) = map_runtime_error(&err);
            return json_error(status, message);
        }

        // TODO(cluster-5-sweep): explicit 400 disagrees with map_runtime_error
        // (Engine/Io → 500). Migrate after auditing wire contract.
        match self
            .admin_use_cases()
            .rebuild_indexes(collection.as_deref())
        {
            Ok(mut indexes) => {
                self.runtime.leave_out_index_counts(&mut indexes);
                json_response(200, crate::presentation::admin_json::indexes_json(&indexes))
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }

    // ------------------------------------------------------------------
    // DDL: Create / Drop / Describe Collection
    // ------------------------------------------------------------------

    pub(crate) fn handle_create_collection(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };

        let Some(name) = payload.get("name").and_then(JsonValue::as_str) else {
            return json_error(400, "field 'name' must be a string");
        };
        if name.trim().is_empty() {
            return json_error(400, "field 'name' cannot be empty");
        }
        let default_ttl_ms = match parse_collection_default_ttl_ms(&payload) {
            Ok(default_ttl_ms) => default_ttl_ms,
            Err(err) => return json_error(400, err.to_string()),
        };

        match self.runtime.create_untyped_collection(name, default_ttl_ms) {
            Ok(()) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "collection".to_string(),
                    JsonValue::String(name.to_string()),
                );
                if let Some(default_ttl_ms) = default_ttl_ms {
                    object.insert(
                        "default_ttl_ms".to_string(),
                        JsonValue::Number(default_ttl_ms as f64),
                    );
                    object.insert(
                        "default_ttl".to_string(),
                        JsonValue::String(format_ttl_ms(default_ttl_ms)),
                    );
                }
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => {
                let (status, message) = map_runtime_error(&err);
                json_error(status, message)
            }
        }
    }

    pub(crate) fn handle_drop_collection(&self, name: &str) -> HttpResponse {
        if name.trim().is_empty() {
            return json_error(400, "collection name cannot be empty");
        }

        match self.runtime.drop_named_collection(name) {
            Ok(()) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert("dropped".to_string(), JsonValue::String(name.to_string()));
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => {
                let (status, message) = map_runtime_error(&err);
                json_error(status, message)
            }
        }
    }

    /// `GET /catalog/collections/{name}` — Red UI collection metadata
    /// contract (issue #736, PRD #735). Returns the model kind,
    /// capability tags, schema + system-column summary, indexes,
    /// retention/TTL, tenant scope, entity count, and the current
    /// principal's action affordances in one payload so the UI can
    /// specialize empty and non-empty collections without probing
    /// data rows. The action envelope is partial today: actions the
    /// backend can prove with the existing coarse `Role` get a
    /// boolean; fine-grained ones return `"allowed":"unknown"` with a
    /// pointer at the deferred security slices (#740/#741).
    pub(crate) fn handle_collection_ui_metadata(
        &self,
        name: &str,
        headers: &std::collections::BTreeMap<String, String>,
    ) -> HttpResponse {
        if name.trim().is_empty() {
            return json_error(400, "collection name cannot be empty");
        }
        let mut snapshot = self.runtime.catalog();
        self.runtime.leave_out_row_counts(&mut snapshot);
        let descriptor = match snapshot.collections.iter().find(|c| c.name == name) {
            Some(d) => d,
            None => {
                // Distinct, authorization-safe behavior: 404 with a
                // body that is identical for "absent" and
                // "not-visible-to-this-principal" so a non-admin
                // probe cannot use the endpoint to enumerate
                // collections. Real tenant-aware visibility lands
                // in #740/#741.
                let mut object = crate::json::Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(false));
                object.insert(
                    "error".to_string(),
                    JsonValue::String("not_found_or_not_visible".to_string()),
                );
                object.insert(
                    "collection".to_string(),
                    JsonValue::String(name.to_string()),
                );
                return json_response(404, JsonValue::Object(object));
            }
        };
        let contract = self.runtime.db().collection_contract(name);
        let default_ttl_ms = self.runtime.db().collection_default_ttl_ms(name);
        let (role, auth_enabled) = self.resolve_ui_principal(headers);
        let body = crate::presentation::catalog_json::collection_ui_metadata_json(
            descriptor,
            contract.as_ref(),
            default_ttl_ms,
            role,
            auth_enabled,
        );
        let mut wrapper = crate::json::Map::new();
        wrapper.insert("ok".to_string(), JsonValue::Bool(true));
        wrapper.insert("collection".to_string(), body);
        json_response(200, JsonValue::Object(wrapper))
    }

    fn resolve_ui_principal(
        &self,
        headers: &std::collections::BTreeMap<String, String>,
    ) -> (Option<crate::auth::Role>, bool) {
        let auth_store = self.auth_store.as_deref();
        let auth_enabled = self.runtime.oauth_validator().is_some()
            || auth_store.is_some_and(|store| store.is_enabled());
        if !auth_enabled {
            return (None, false);
        }
        let token = headers
            .get("authorization")
            .and_then(|v| v.strip_prefix("Bearer "));
        match token {
            Some(tok) => {
                match super::routing::resolve_bearer_role(tok, &self.runtime, auth_store) {
                    super::routing::BearerOutcome::Valid(role) => (Some(role), true),
                    _ => (None, true),
                }
            }
            None => (None, true),
        }
    }

    pub(crate) fn handle_describe_collection(&self, name: &str) -> HttpResponse {
        let store = self.runtime.db().store();
        match store.get_collection(name) {
            Some(manager) => {
                let count =
                    if crate::runtime::rls_injection::caller_reads_a_part(&self.runtime, name) {
                        crate::catalog::COUNT_LEFT_OUT
                    } else {
                        manager.count()
                    };
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "collection".to_string(),
                    JsonValue::String(name.to_string()),
                );
                object.insert(
                    "entity_count".to_string(),
                    crate::presentation::catalog_json::count_json(count),
                );
                if let Some(default_ttl_ms) = self.runtime.db().collection_default_ttl_ms(name) {
                    object.insert(
                        "default_ttl_ms".to_string(),
                        JsonValue::Number(default_ttl_ms as f64),
                    );
                    object.insert(
                        "default_ttl".to_string(),
                        JsonValue::String(format_ttl_ms(default_ttl_ms)),
                    );
                }
                if let Some(contract) = self.runtime.db().collection_contract(name) {
                    object.insert("contract_present".to_string(), JsonValue::Bool(true));
                    object.insert(
                        "contract".to_string(),
                        crate::presentation::catalog_json::collection_contract_json(&contract),
                    );
                } else {
                    object.insert("contract_present".to_string(), JsonValue::Bool(false));
                }
                json_response(200, JsonValue::Object(object))
            }
            None => json_error(404, format!("collection '{}' not found", name)),
        }
    }
}

#[cfg(test)]
mod b146_tests {
    use super::*;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::RedDBOptions;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;

    const CANARY: &str = "B146_PRIVATE_CANARY";

    fn on_large_stack(body: fn()) {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(body)
            .expect("spawn fixture")
            .join()
            .expect("fixture");
    }

    /// One request over a real socket.
    fn call(
        server: &RedDBServer,
        token: &str,
        method: &str,
        path: &str,
        body: &str,
    ) -> (u16, String) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind local HTTP");
        let address = listener.local_addr().expect("local address");
        let server = server.clone();
        let serving = std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(move || server.serve_one_on(listener).expect("serve"))
            .expect("server thread");
        let mut stream = TcpStream::connect(address).expect("connect");
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(30)))
            .expect("read timeout");
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).expect("request");
        let mut response = String::new();
        stream.read_to_string(&mut response).expect("response");
        serving.join().expect("server thread");
        let (head, body) = response.split_once("\r\n\r\n").expect("HTTP response");
        let status = head
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("HTTP status");
        (status, body.to_string())
    }

    struct Fixture {
        server: RedDBServer,
        /// (label, token) of every caller that must be refused.
        refused: Vec<(&'static str, String)>,
        writer: String,
        admin: String,
        // Last, so the server closes its files before the directory goes.
        _dir: tempfile::TempDir,
    }

    fn sql(runtime: &RedDBRuntime, statement: &str) {
        runtime
            .execute_query(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().expect("temporary directory");
        let options = RedDBOptions::persistent(dir.path().join("b146.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        sql(&runtime, "CREATE TABLE b146_t (id INTEGER, note TEXT)");
        sql(
            &runtime,
            &format!("INSERT INTO b146_t (id, note) VALUES (1, '{CANARY}')"),
        );
        sql(&runtime, "CREATE VECTOR b146_v DIM 2 METRIC cosine");
        sql(
            &runtime,
            &format!("INSERT INTO b146_v VECTOR (dense, content) VALUES ([1.0, 0.0], '{CANARY}')"),
        );
        sql(&runtime, "CREATE COLLECTION b146_chain KIND blockchain");
        sql(
            &runtime,
            "CREATE TREE org IN b146_tree ROOT LABEL company MAX_CHILDREN 4",
        );

        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (name, role) in [
            ("denied", Role::Write),
            ("nopolicy", Role::Write),
            ("reader", Role::Read),
            ("writer", Role::Write),
            ("root", Role::Admin),
        ] {
            auth.create_user(name, "pw", role).expect("user");
        }
        auth.create_user_in_tenant(Some("acme"), "tenant_writer", "pw", Role::Write)
            .expect("tenant user");
        for (id, statement) in [
            (
                "b146_allow",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "b146_deny",
                r#"{"effect":"deny","actions":["*"],"resources":["collection:b146_*"]}"#,
            ),
        ] {
            let policy = format!(r#"{{"id":"{id}","version":1,"statements":[{statement}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
        }
        for (user, policy) in [
            ("denied", "b146_allow"),
            ("denied", "b146_deny"),
            ("writer", "b146_allow"),
            ("root", "b146_allow"),
        ] {
            auth.attach_policy(PrincipalRef::User(UserId::platform(user)), policy)
                .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let login = |name: &str| auth.authenticate(name, "pw").expect("login").token;
        Fixture {
            refused: vec![
                ("explicit deny", login("denied")),
                ("no policy", login("nopolicy")),
                ("read role", login("reader")),
                (
                    "other tenant",
                    auth.authenticate_in_tenant(Some("acme"), "tenant_writer", "pw")
                        .expect("tenant login")
                        .token,
                ),
            ],
            writer: login("writer"),
            admin: login("root"),
            server,
            _dir: dir,
        }
    }

    fn refused(status: u16) -> bool {
        matches!(status, 401 | 403)
    }

    #[test]
    fn b146_collection_routes_enforce_the_callers_privileges() {
        on_large_stack(|| {
            let f = fixture();
            let store = f.server.runtime.db().store();
            let rows = |name: &str| store.get_collection(name).map(|manager| manager.count());
            let (table_rows, vector_rows) = (rows("b146_t"), rows("b146_v"));
            let node = r#"{"parent_id":1,"node":{"label":"x"}}"#;
            for (who, token) in &f.refused {
                for (method, path, body) in [
                    ("DELETE", "/collections/b146_t", ""),
                    ("DELETE", "/v1/collections/b146_v", ""),
                    ("POST", "/collections", r#"{"name":"b146_new"}"#),
                    (
                        "POST",
                        "/vectors/cluster",
                        r#"{"collection":"b146_v","k":1}"#,
                    ),
                    ("GET", "/logs/b146_t/query", ""),
                    ("GET", "/logs/b146_t/query?since=0", ""),
                    ("GET", "/logs/b146_t/query?limit=18446744073709551614", ""),
                    ("POST", "/logs/b146_t/append", r#"{"note":"forged"}"#),
                    ("POST", "/logs/b146_t/retention", ""),
                    ("GET", "/collections/b146_chain/chain-tip", ""),
                    ("GET", "/collections/b146_t/indexes", ""),
                    ("POST", "/collections/b146_t/indexes/rebuild", ""),
                    ("POST", "/indexes/rebuild", r#"{"collection":"b146_t"}"#),
                    ("POST", "/indexes/rebuild", ""),
                    (
                        "POST",
                        "/collections/b146_tree/trees",
                        r#"{"name":"other","root":{"label":"r"},"default_max_children":2}"#,
                    ),
                    ("POST", "/collections/b146_tree/trees/org/nodes", node),
                    (
                        "POST",
                        "/collections/b146_tree/trees/org/move",
                        r#"{"node_id":1,"parent_id":1}"#,
                    ),
                    ("POST", "/collections/b146_tree/trees/org/validate", ""),
                    ("POST", "/collections/b146_tree/trees/org/rebalance", ""),
                    ("DELETE", "/collections/b146_tree/trees/org/nodes/1", ""),
                    ("DELETE", "/collections/b146_tree/trees/org", ""),
                    (
                        "POST",
                        "/query",
                        r#"{"query":"TREE VALIDATE b146_tree.org"}"#,
                    ),
                    (
                        "POST",
                        "/query",
                        r#"{"query":"TREE REBALANCE b146_tree.org"}"#,
                    ),
                ] {
                    let (status, text) = call(&f.server, token, method, path, body);
                    // For a statement the engine checks the role.
                    let by_role = path == "/query"
                        && status == 400
                        && text.contains("permission denied: principal=");
                    assert!(
                        refused(status) || by_role,
                        "{who}: {method} {path} {body}: {status} {text}"
                    );
                    assert!(
                        !text.contains(CANARY),
                        "{who}: {method} {path} leaked: {text}"
                    );
                }
            }
            assert_eq!(rows("b146_t"), table_rows, "no refused call may write");
            assert_eq!(rows("b146_v"), vector_rows, "no refused call may drop");
            assert!(rows("b146_new").is_none(), "no refused call may create");

            // The same routes keep working for a caller that holds the privilege.
            for token in [&f.writer, &f.admin] {
                for (method, path, body, canary) in [
                    (
                        "POST",
                        "/vectors/cluster",
                        r#"{"collection":"b146_v","k":1}"#,
                        true,
                    ),
                    ("GET", "/logs/b146_t/query", "", true),
                    (
                        "GET",
                        "/logs/b146_t/query?limit=18446744073709551614",
                        "",
                        true,
                    ),
                    ("GET", "/collections/b146_chain/chain-tip", "", false),
                    ("GET", "/collections/b146_t/indexes", "", false),
                    ("POST", "/collections/b146_t/indexes/rebuild", "", false),
                    ("POST", "/indexes/rebuild", "", false),
                    (
                        "POST",
                        "/collections/b146_tree/trees/org/validate",
                        "",
                        false,
                    ),
                    ("POST", "/collections", r#"{"name":"b146_made"}"#, false),
                    ("DELETE", "/collections/b146_made", "", false),
                ] {
                    let (status, text) = call(&f.server, token, method, path, body);
                    assert_eq!(status, 200, "{method} {path}: {text}");
                    assert_eq!(text.contains(CANARY), canary, "{method} {path}: {text}");
                }
            }
            let (status, text) = call(&f.server, &f.writer, "DELETE", "/collections/b146_t", "");
            assert_eq!(status, 200, "{text}");
            assert!(rows("b146_t").is_none());
        });
    }

    #[test]
    fn b146_log_routes_protect_system_and_row_restricted_collections() {
        on_large_stack(|| {
            let f = fixture();
            let store = f.server.runtime.db().store();
            store
                .try_set_config_tree("b146.setting", &crate::json!(CANARY))
                .expect("config");
            for name in ["red.config", "red_config"] {
                let path = format!("/logs/{name}/query");
                for (who, token) in f.refused.iter().chain([&("writer", f.writer.clone())]) {
                    let (status, text) = call(&f.server, token, "GET", &path, "");
                    assert!(refused(status), "{who} {name}: {status} {text}");
                    assert!(!text.contains(CANARY));
                }
                for token in [&f.writer, &f.admin] {
                    let path = format!("/logs/{name}/append");
                    let (status, text) = call(&f.server, token, "POST", &path, r#"{"key":"x"}"#);
                    assert_eq!(status, 403, "{name}: {text}");
                }
            }

            // Reading a log that does not exist must not create it.
            let (status, text) = call(&f.server, &f.writer, "GET", "/logs/b146_absent/query", "");
            assert_eq!(status, 200, "{text}");
            assert!(store.get_collection("b146_absent").is_none());

            // Raw rows cannot honor row policies, so the route refuses them;
            // clustering applies the policy and returns only permitted rows.
            sql(
                &f.server.runtime,
                "ALTER TABLE b146_t ENABLE ROW LEVEL SECURITY",
            );
            let (status, text) = call(&f.server, &f.writer, "GET", "/logs/b146_t/query", "");
            assert_eq!(status, 403, "{text}");
            sql(
                &f.server.runtime,
                "ALTER TABLE b146_v ENABLE ROW LEVEL SECURITY",
            );
            let body = r#"{"collection":"b146_v","k":1}"#;
            let (_, text) = call(&f.server, &f.writer, "POST", "/vectors/cluster", body);
            assert!(!text.contains(CANARY), "{text}");
        });
    }

    #[test]
    fn b146_drop_by_name_targets_only_that_collection() {
        on_large_stack(|| {
            let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            let store = runtime.db().store();
            store.create_collection("keep").expect("collection");
            for name in [
                "Mixed-Case",
                "with space",
                "table",
                "dotted.name",
                "sales_2026",
            ] {
                store.create_collection(name).expect(name);
                runtime.drop_named_collection(name).expect(name);
                assert!(store.get_collection(name).is_none(), "{name}");
            }
            for name in [
                "keep\"; DROP COLLECTION \"keep",
                "x\\\"; DROP COLLECTION keep; --",
                "keep\" --",
                "red.config",
            ] {
                assert!(runtime.drop_named_collection(name).is_err(), "{name}");
            }
            assert!(store.get_collection("keep").is_some());
        });
    }
}
