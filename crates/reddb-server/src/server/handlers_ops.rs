use super::*;
use crate::application::ttl_payload::{format_ttl_ms, parse_collection_default_ttl_ms};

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
            let required = if dry_run {
                vec!["query"]
            } else {
                vec!["query", "write", "repair"]
            };
            // `missing` comes from the request — route through the JSON-boundary guard (ADR 0010 §3 / #178).
            let error_msg = format!("warmup precondition not met: {}", missing.join(", "));
            let error = crate::json_field::SerializedJsonField::tainted(&error_msg);
            return json_response(
                503,
                crate::json!({
                    "ready": false,
                    "query_ready": query_ready,
                    "write_ready": write_ready,
                    "repair_ready": repair_ready,
                    "required": required,
                    "missing": missing,
                    "error": error,
                    "readiness": serverless_readiness_summary_to_json(
                        query_ready,
                        write_ready,
                        repair_ready,
                        &health,
                        &authority,
                    ),
                }),
            );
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
        let mut failed_reasons: Vec<JsonValue> = Vec::new();
        let record_named_failure =
            |kind: &str, name: &str, err: String, bucket: &mut Vec<JsonValue>, all: &mut Vec<JsonValue>| {
                let failure = crate::json!({ "kind": kind, "name": name, "error": err });
                bucket.push(failure.clone());
                all.push(failure);
            };

        if !dry_run {
            for name in &plan.indexes {
                match self.admin_use_cases().warmup_index(name) {
                    Ok(index) => {
                        ready_indexes.push(crate::presentation::admin_json::index_json(&index))
                    }
                    Err(err) => record_named_failure(
                        "index",
                        name,
                        err.to_string(),
                        &mut failed_indexes,
                        &mut failed_reasons,
                    ),
                }
            }

            for name in &plan.graph_projections {
                if let Err(err) = self.admin_use_cases().mark_graph_projection_materializing(name) {
                    record_named_failure(
                        "graph_projection",
                        name,
                        err.to_string(),
                        &mut failed_graph,
                        &mut failed_reasons,
                    );
                    continue;
                }
                match self.admin_use_cases().materialize_graph_projection(name) {
                    Ok(projection) => ready_graph.push(
                        crate::presentation::admin_json::graph_projection_json(&projection),
                    ),
                    Err(err) => {
                        let _ = self.admin_use_cases().fail_graph_projection(name);
                        record_named_failure(
                            "graph_projection",
                            name,
                            err.to_string(),
                            &mut failed_graph,
                            &mut failed_reasons,
                        );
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
                        let mut id = job.kind.clone();
                        if let Some(projection) = &job.projection {
                            id.push(':');
                            id.push_str(projection);
                        }
                        let err_str = err.to_string();
                        let failure = crate::json!({
                            "kind": "analytics_job",
                            "id": id,
                            "error": err_str,
                        });
                        failed_jobs.push(failure.clone());
                        failed_reasons.push(failure);
                    }
                }
            }

            if plan.includes_native_artifacts {
                match self.native_use_cases().warmup_vector_artifacts() {
                    Ok(batch) => {
                        native_artifacts = Some(crate::json!({
                            "status": "executed",
                            "batch": crate::presentation::native_state_json::native_vector_artifact_batch_json(&batch),
                        }));
                    }
                    Err(err) => {
                        let err_str = err.to_string();
                        failed_reasons.push(crate::json!({
                            "kind": "native_artifacts",
                            "error": err_str,
                        }));
                    }
                }
            }
        }

        if native_artifacts.is_none() && plan.includes_native_artifacts {
            let (status, error) = if dry_run {
                ("not_executed", "dry_run")
            } else {
                ("failed", "warmup failed")
            };
            native_artifacts = Some(crate::json!({ "status": status, "error": error }));
        }

        let JsonValue::Object(mut object) = crate::json!({
            "dry_run": dry_run,
            "force": force,
            "plan": crate::presentation::serverless_json::serverless_warmup_plan_json(&plan),
            "results": crate::json!({
                "indexes_ready": JsonValue::Array(ready_indexes),
                "indexes_failed": JsonValue::Array(failed_indexes),
                "graph_projections_ready": JsonValue::Array(ready_graph),
                "graph_projections_failed": JsonValue::Array(failed_graph),
                "analytics_jobs_queued": JsonValue::Array(ready_jobs),
                "analytics_jobs_failed": JsonValue::Array(failed_jobs),
                "native_artifacts": native_artifacts.unwrap_or(JsonValue::Null),
            }),
            "readiness": serverless_readiness_summary_to_json(
                query_ready,
                write_ready,
                repair_ready,
                &health,
                &authority,
            ),
            "ok": failed_reasons.is_empty(),
        }) else {
            unreachable!()
        };
        if !failed_reasons.is_empty() {
            object.insert("failures".to_string(), JsonValue::Array(failed_reasons));
        }
        json_response(200, JsonValue::Object(object))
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
            return json_response(
                503,
                crate::json!({
                    "ready": false,
                    "query_ready": query_ready,
                    "write_ready": write_ready,
                    "repair_ready": repair_ready,
                    "required": vec!["repair"],
                    "missing": vec!["repair"],
                    "error": "reclaim precondition not met: repair",
                    "readiness": serverless_readiness_summary_to_json(
                        query_ready,
                        write_ready,
                        repair_ready,
                        &health,
                        &authority,
                    ),
                }),
            );
        }

        let mut operations_executed = Vec::new();
        let mut failures = Vec::new();
        if !dry_run {
            for operation in &operations {
                let outcome = match operation.as_str() {
                    "maintenance" => self.native_use_cases().run_maintenance(),
                    "retention" => self.native_use_cases().apply_retention_policy(),
                    "checkpoint" => self.native_use_cases().checkpoint(),
                    _ => continue,
                };
                let entry = match outcome {
                    Ok(()) => crate::json!({ "operation": operation, "ok": true }),
                    Err(err) => {
                        let err_str = err.to_string();
                        failures.push(format!("{operation}: {err_str}"));
                        crate::json!({ "operation": operation, "ok": false, "error": err_str })
                    }
                };
                operations_executed.push(entry);
            }
        }

        let results = if dry_run {
            crate::json!({ "status": "not_executed" })
        } else {
            crate::json!({
                "executed": JsonValue::Array(operations_executed),
                "failure_count": failures.len(),
            })
        };
        json_response(
            200,
            crate::json!({
                "dry_run": dry_run,
                "operations": operations,
                "results": results,
                "readiness": serverless_readiness_summary_to_json(
                    query_ready,
                    write_ready,
                    repair_ready,
                    &health,
                    &authority,
                ),
                "ok": failures.is_empty(),
            }),
        )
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

        // TODO(cluster-5-sweep): explicit 400 disagrees with map_runtime_error
        // (Engine/Io → 500). Migrate after auditing wire contract.
        match self
            .admin_use_cases()
            .rebuild_indexes(collection.as_deref())
        {
            Ok(indexes) => {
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

        match self.runtime.db().store().create_collection(name) {
            Ok(()) => {
                if let Some(default_ttl_ms) = default_ttl_ms {
                    self.runtime
                        .db()
                        .set_collection_default_ttl_ms(name, default_ttl_ms);
                }
                if let Err(err) = self.runtime.db().persist_metadata() {
                    return json_error(500, err.to_string());
                }

                let JsonValue::Object(mut object) =
                    crate::json!({ "ok": true, "collection": name })
                else {
                    unreachable!()
                };
                if let Some(default_ttl_ms) = default_ttl_ms {
                    object.insert("default_ttl_ms".to_string(), JsonValue::Number(default_ttl_ms as f64));
                    object.insert("default_ttl".to_string(), JsonValue::String(format_ttl_ms(default_ttl_ms)));
                }
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => json_error(400, format!("{err:?}")),
        }
    }

    pub(crate) fn handle_drop_collection(&self, name: &str) -> HttpResponse {
        if name.trim().is_empty() {
            return json_error(400, "collection name cannot be empty");
        }

        match self.runtime.db().store().drop_collection(name) {
            Ok(()) => {
                self.runtime.db().clear_collection_default_ttl_ms(name);
                if let Err(err) = self.runtime.db().persist_metadata() {
                    return json_error(500, err.to_string());
                }
                json_response(200, crate::json!({ "ok": true, "dropped": name }))
            }
            Err(err) => json_error(400, format!("{err:?}")),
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
        let snapshot = self.runtime.catalog();
        let descriptor = match snapshot.collections.iter().find(|c| c.name == name) {
            Some(d) => d,
            None => {
                return json_response(
                    404,
                    crate::json!({
                        "ok": false,
                        "error": "not_found_or_not_visible",
                        "collection": name,
                    }),
                );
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
        json_response(200, crate::json!({ "ok": true, "collection": body }))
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
                let count = manager.count();
                let contract = self.runtime.db().collection_contract(name);
                let JsonValue::Object(mut object) = crate::json!({
                    "ok": true,
                    "collection": name,
                    "entity_count": count,
                    "contract_present": contract.is_some(),
                }) else {
                    unreachable!()
                };
                if let Some(default_ttl_ms) = self.runtime.db().collection_default_ttl_ms(name) {
                    object.insert("default_ttl_ms".to_string(), JsonValue::Number(default_ttl_ms as f64));
                    object.insert("default_ttl".to_string(), JsonValue::String(format_ttl_ms(default_ttl_ms)));
                }
                if let Some(contract) = contract {
                    object.insert(
                        "contract".to_string(),
                        crate::presentation::catalog_json::collection_contract_json(&contract),
                    );
                }
                json_response(200, JsonValue::Object(object))
            }
            None => json_error(404, format!("collection '{}' not found", name)),
        }
    }
}
