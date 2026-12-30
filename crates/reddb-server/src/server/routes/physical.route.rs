use crate::presentation::{
    admin_json, native_json, native_state_json, ops_json, query_result_json,
};
use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteRequest,
    RouteStability,
};
use crate::server::routes::common::{
    collection_access_deny, routes, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
use crate::server::*;
use reddb_rql::ast::PolicyAction;

const PHYSICAL_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "physical",
    audience: RouteAudience::Operator,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

fn layout_json<T>(
    server: &RedDBServer,
    fetch: impl FnOnce() -> RedDBResult<T>,
    encode: impl FnOnce(T) -> JsonValue,
) -> Option<HttpResponse> {
    if !server.runtime.caller_may_see_layout() {
        return Some(json_error(
            403,
            "platform admin required, with the right to read every collection",
        ));
    }
    Some(match fetch() {
        Ok(val) => json_response(200, encode(val)),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn native_or_err<T>(
    err_status: u16,
    res: RedDBResult<T>,
    encode: impl FnOnce(T) -> JsonValue,
) -> Option<HttpResponse> {
    Some(match res {
        Ok(val) => json_response(200, encode(val)),
        Err(err) => json_error(err_status, err.to_string()),
    })
}

fn native_op_ok(res: RedDBResult<()>, msg: &str) -> Option<HttpResponse> {
    Some(match res {
        Ok(()) => json_ok(msg),
        Err(err) => json_error(500, err.to_string()),
    })
}

fn native_op_bool(
    res: RedDBResult<bool>,
    ok_msg: &str,
    conflict_msg: &str,
) -> Option<HttpResponse> {
    Some(match res {
        Ok(true) => json_ok(ok_msg),
        Ok(false) => json_error(409, conflict_msg),
        Err(err) => json_error(500, err.to_string()),
    })
}

const PHYSICAL_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 physical ops path";
    Get "/physical/metadata" => "/v1/ops/physical/metadata" | "physical.metadata" => |s, _| layout_json(s, || s.native_use_cases().physical_metadata(), |m| m.to_json_value()),
    Get "/physical/native-header" => "/v1/ops/physical/native-header" | "physical.native_header" => |s, _| layout_json(s, || s.native_use_cases().native_header(), native_json::native_header_json),
    Get "/physical/native-collection-roots" => "/v1/ops/physical/native-collection-roots" | "physical.native_collection_roots" => |s, _| layout_json(s, || s.native_use_cases().native_collection_roots(), |r| native_json::collection_roots_json(&r)),
    Get "/physical/native-manifest" => "/v1/ops/physical/native-manifest" | "physical.native_manifest" => |s, _| layout_json(s, || s.native_use_cases().native_manifest_summary(), |m| native_json::native_manifest_summary_json(&m)),
    Get "/physical/native-registry" => "/v1/ops/physical/native-registry" | "physical.native_registry" => |s, _| layout_json(s, || s.native_use_cases().native_registry_summary(), |r| ops_json::native_registry_summary_json(&r)),
    Get "/physical/native-recovery" => "/v1/ops/physical/native-recovery" | "physical.native_recovery" => |s, _| layout_json(s, || s.native_use_cases().native_recovery_summary(), |r| native_state_json::native_recovery_summary_json(&r)),
    Get "/physical/native-catalog" => "/v1/ops/physical/native-catalog" | "physical.native_catalog" => |s, _| layout_json(s, || s.native_use_cases().native_catalog_summary(), |c| native_state_json::native_catalog_summary_json(&c)),
    Get "/physical/native-metadata-state" => "/v1/ops/physical/native-metadata-state" | "physical.native_metadata_state" => |s, _| layout_json(s, || s.native_use_cases().native_metadata_state_summary(), |m| native_state_json::native_metadata_state_summary_json(&m)),
    Get "/physical/authority" => "/v1/ops/physical/authority" | "physical.authority" => |s, _| layout_json(s, || Ok(s.native_use_cases().physical_authority_status()), |a| ops_json::physical_authority_status_json(&a)),
    Get "/physical/native-state" => "/v1/ops/physical/native-state" | "physical.native_state" => |s, _| layout_json(s, || s.native_use_cases().native_physical_state(), |st| native_state_json::native_physical_state_json(&st, native_json::native_header_json, native_json::collection_roots_json, native_json::native_manifest_summary_json, ops_json::native_registry_summary_json)),
    Get "/physical/native-vector-artifacts" => "/v1/ops/physical/native-vector-artifacts" | "physical.native_vector_artifacts" => |s, _| layout_json(s, || s.native_use_cases().native_vector_artifact_pages(), |p| native_state_json::native_vector_artifact_pages_json(&p)),
    Get "/physical/native-vector-artifacts/inspect" => "/v1/ops/physical/native-vector-artifacts/inspect" | "physical.native_vector_artifacts.inspect" => |s, _| layout_json(s, || s.native_use_cases().inspect_vector_artifacts(), |b| native_state_json::native_vector_artifact_batch_json(&b)),
    Get "/physical/native-header/repair-policy" => "/v1/ops/physical/native-header/repair-policy" | "physical.native_header.repair_policy" => |s, _| layout_json(s, || s.native_use_cases().native_header_repair_policy(), |p| native_json::repair_policy_json(&p)),
    Post "/physical/native-header/repair" => "/v1/ops/physical/native-header/repair" | "physical.native_header.repair" => |s, _| native_or_err(500, s.native_use_cases().repair_native_header_from_metadata(), |p| native_json::repair_policy_json(&p)),
    Post "/physical/metadata/rebuild" => "/v1/ops/physical/metadata/rebuild" | "physical.metadata.rebuild" => |s, _| native_op_bool(s.native_use_cases().rebuild_physical_metadata_from_native_state(), "physical metadata rebuilt from native state", "native state is not available for metadata rebuild"),
    Post "/physical/native-state/repair" => "/v1/ops/physical/native-state/repair" | "physical.native_state.repair" => |s, _| native_op_bool(s.native_use_cases().repair_native_physical_state_from_metadata(), "native physical state republished from physical metadata", "native physical state repair is not available in this mode"),
    Post "/physical/native-vector-artifacts/warmup" => "/v1/ops/physical/native-vector-artifacts/warmup" | "physical.native_vector_artifacts.warmup" => |s, _| native_or_err(500, s.native_use_cases().warmup_vector_artifacts(), |b| native_state_json::native_vector_artifact_batch_json(&b)),
    Get "/collections/:collection/native-vector-artifacts/inspect" => "/v1/ops/physical/collections/:collection/native-vector-artifacts/inspect" | "physical.collections.vector_artifacts.inspect" => |s, r| physical_col_vector_artifact(s, r, PolicyAction::Select, false),
    Post "/collections/:collection/native-vector-artifacts/warmup" => "/v1/ops/physical/collections/:collection/native-vector-artifacts/warmup" | "physical.collections.vector_artifacts.warmup" => |s, r| physical_col_vector_artifact(s, r, PolicyAction::Update, true),
    Get "/manifest" => "/v1/ops/physical/manifest" | "physical.manifest" => physical_manifest,
    Get "/roots" => "/v1/ops/physical/roots" | "physical.roots" => physical_roots,
    Get "/snapshots" => "/v1/ops/physical/snapshots" | "physical.snapshots" => |s, _| native_or_err(404, s.native_use_cases().snapshots(), |v| native_json::snapshots_json(&v)),
    Get "/exports" => "/v1/ops/physical/exports" | "physical.exports" => |s, _| native_or_err(404, s.native_use_cases().exports(), |v| native_json::exports_json(&v)),
    Get "/indexes" => "/v1/ops/physical/indexes" | "physical.indexes" => physical_indexes,
    Get "/stats" => "/v1/ops/physical/stats" | "physical.stats" => |s, _| Some(json_response(200, query_result_json::runtime_stats_json(&s.runtime.stats_for_caller()))),
    Post "/checkpoint" => "/v1/ops/physical/checkpoint" | "physical.checkpoint" => physical_checkpoint,
    Post "/snapshot" => "/v1/ops/physical/snapshots" | "physical.snapshot.create" => |s, _| native_or_err(500, s.native_use_cases().create_snapshot(), |v| native_json::snapshot_descriptor_json(&v)),
    Post "/export" => "/v1/ops/physical/exports" | "physical.export.create" => |s, r| Some(s.handle_export(r.body.to_vec())),
    Post "/indexes/rebuild" => "/v1/ops/physical/indexes/rebuild" | "physical.indexes.rebuild" => |s, r| Some(s.handle_rebuild_indexes(r.body.to_vec(), None)),
    Post "/retention/apply" => "/v1/ops/physical/retention/apply" | "physical.retention.apply" => |s, _| native_op_ok(s.native_use_cases().apply_retention_policy(), "retention policy applied"),
    Post "/maintenance" => "/v1/ops/physical/maintenance" | "physical.maintenance" => |s, _| native_op_ok(s.native_use_cases().run_maintenance(), "maintenance completed"),
    Get "/collections/:collection/indexes" => "/v1/ops/physical/collections/:collection/indexes" | "physical.collections.indexes" => physical_collections_indexes,
    Post "/collections/:collection/indexes/rebuild" => "/v1/ops/physical/collections/:collection/indexes/rebuild" | "physical.collections.indexes.rebuild" => |s, r| Some(s.handle_rebuild_indexes(r.body.to_vec(), Some(r.matched.params.get("collection")?))),
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(PHYSICAL_USER, PHYSICAL_ROUTES);
}

fn physical_manifest(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(deny) = req
        .query
        .get("collection")
        .and_then(|c| collection_access_deny(server, req, PolicyAction::Select, c))
    {
        return Some(deny);
    }
    native_or_err(
        404,
        server.native_use_cases().manifest_events_filtered(
            req.query.get("collection").map(String::as_str),
            req.query.get("kind").map(String::as_str),
            req.query
                .get("since_snapshot")
                .and_then(|value| value.parse::<u64>().ok()),
        ),
        |mut events| {
            server
                .runtime
                .retain_listable(&mut events, |event| Some(event.collection.as_str()));
            native_json::manifest_events_json(&events)
        },
    )
}

fn physical_roots(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    native_or_err(
        404,
        server.native_use_cases().collection_roots(),
        |mut roots| {
            let hidden = server.runtime.hidden_collections_for_caller();
            roots.retain(|name, _| !hidden.contains(name));
            native_json::collection_roots_json(&roots)
        },
    )
}

fn physical_indexes(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let mut indexes = server.runtime.indexes();
    server
        .runtime
        .retain_listable(&mut indexes, |index| index.collection.as_deref());
    server.runtime.leave_out_index_counts(&mut indexes);
    Some(json_response(200, admin_json::indexes_json(&indexes)))
}

fn physical_checkpoint(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let body = crate::server::request_body::parse_json_body_allow_empty(req.body).ok();
    let defer = match body
        .as_ref()
        .and_then(|body| body.get("defer_read_collections"))
    {
        None => false,
        Some(value) => match value.as_bool() {
            Some(defer) => defer,
            None => {
                return Some(json_error(
                    400,
                    "'defer_read_collections' must be a boolean",
                ))
            }
        },
    };
    if !defer {
        return native_op_ok(
            server.native_use_cases().checkpoint(),
            "checkpoint completed",
        );
    }
    native_or_err(
        500,
        server.runtime.checkpoint_deferring_read_collections(),
        |deferred| {
            crate::json!({
                "ok": true,
                "message": "checkpoint completed",
                "deferral_available": deferred.is_some(),
                "deferred_collections": JsonValue::Array(
                    deferred
                        .unwrap_or_default()
                        .into_iter()
                        .map(JsonValue::String)
                        .collect(),
                ),
            })
        },
    )
}

fn physical_col_vector_artifact(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    action: PolicyAction,
    warmup: bool,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = collection_access_deny(server, req, action, collection) {
        return Some(deny);
    }
    let input = InspectNativeArtifactInput {
        collection: collection.to_string(),
        artifact_kind: req.query.get("kind").cloned(),
    };
    let res = if warmup {
        server.native_use_cases().warmup_vector_artifact(input)
    } else {
        server.native_use_cases().inspect_vector_artifact(input)
    };
    native_or_err(404, res, |a| {
        native_state_json::native_vector_artifact_inspection_json(&a)
    })
}

fn physical_collections_indexes(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = collection_access_deny(server, req, PolicyAction::Select, collection) {
        return Some(deny);
    }
    let mut indexes = server.runtime.indexes_for_collection(collection);
    server.runtime.leave_out_index_counts(&mut indexes);
    Some(json_response(200, admin_json::indexes_json(&indexes)))
}

#[cfg(test)]
mod checkpoint_route_tests {
    use crate::server::transport::HttpRequest;
    use crate::server::RedDBServer;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::collections::BTreeMap;

    fn post(server: &RedDBServer, body: &str) -> (u16, String) {
        let response = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/checkpoint".to_string(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: body.as_bytes().to_vec(),
        });
        (
            response.status,
            String::from_utf8_lossy(&response.body).into_owned(),
        )
    }

    fn local_store(directory: &std::path::Path) -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.join("route.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        runtime.exec("CREATE TABLE busy (id INTEGER PRIMARY KEY, score INTEGER)");
        for start in (0..20_000).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, {})", id % 7))
                .collect::<Vec<_>>()
                .join(",");
            runtime.exec(&format!("INSERT INTO busy (id, score) VALUES {values}"));
        }
        runtime.checkpoint().expect("baseline");
        runtime.exec("UPDATE busy SET score = score + 1 WHERE id < 100");
        runtime
    }

    #[test]
    fn the_checkpoint_route_defers_a_scanned_table_only_when_asked() {
        let directory = tempfile::tempdir().expect("temporary store");
        let runtime = local_store(directory.path());
        let manager = runtime.db().store().get_collection("busy").expect("busy");
        let server = RedDBServer::new(runtime);

        let (status, body) = post(&server, r#"{"defer_read_collections": "yes"}"#);
        assert_eq!(status, 400, "{body}");
        let mut resident = std::collections::HashSet::new();
        manager.for_each_entity(|entity| {
            resident.insert(entity.id);
            true
        });
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let scan = std::thread::spawn(move || {
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if resident.contains(&entity.id) {
                        return true;
                    }
                    let _ = entered.send(());
                    let _ = release_rx.recv_timeout(std::time::Duration::from_secs(60));
                    false
                })
                .expect("scan");
        });
        entered_rx.recv().expect("the scan began");
        let (status, body) = post(&server, r#"{"defer_read_collections": true}"#);
        drop(release);
        scan.join().expect("scan thread");
        assert_eq!(status, 200, "{body}");
        assert!(body.contains(r#""deferral_available":true"#), "{body}");
        assert!(
            body.contains(r#""deferred_collections":["busy"]"#),
            "{body}"
        );
        let (status, body) = post(&server, "");
        assert_eq!(status, 200, "{body}");
        assert!(!body.contains("deferred_collections"), "{body}");
        let (status, body) = post(&server, r#"{"defer_read_collections": true}"#);
        assert_eq!(status, 200, "{body}");
        assert!(body.contains(r#""deferred_collections":[]"#), "{body}");
        for unparsable in ["{not json", "checkpoint please"] {
            let (status, body) = post(&server, unparsable);
            assert_eq!(status, 200, "{unparsable}: {body}");
            assert!(body.contains("checkpoint completed"), "{body}");
            assert!(!body.contains("deferred_collections"), "{body}");
        }
    }

    #[test]
    fn the_checkpoint_route_says_when_deferral_is_not_available() {
        let directory = tempfile::tempdir().expect("temporary store");
        let mut options = RedDBOptions::persistent(directory.path().join("remote.rdb"))
            .with_atomic_remote_backend(std::sync::Arc::new(crate::storage::backend::LocalBackend));
        options.remote_key = Some(
            directory
                .path()
                .join("remote-snapshot")
                .to_string_lossy()
                .into_owned(),
        );
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let server = RedDBServer::new(runtime);
        let (status, body) = post(&server, r#"{"defer_read_collections": true}"#);
        assert_eq!(status, 200, "{body}");
        assert!(body.contains(r#""deferral_available":false"#), "{body}");
        assert!(body.contains(r#""deferred_collections":[]"#), "{body}");
    }
}
