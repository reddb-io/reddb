use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

const PHYSICAL_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const PHYSICAL_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "physical",
    audience: RouteAudience::Operator,
    auth: RouteAuth::UserRequired,
    surfaces: PHYSICAL_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const PHYSICAL_ROUTES: &[RouteEntry] = route_table! {
    Get "/physical/metadata"
        => physical_metadata, "physical.metadata", "physical ops", "/v1/ops/physical/metadata";
    Get "/physical/native-header"
        => physical_native_header, "physical.native_header", "physical ops",
            "/v1/ops/physical/native-header";
    Get "/physical/native-collection-roots"
        => physical_native_collection_roots, "physical.native_collection_roots", "physical ops",
            "/v1/ops/physical/native-collection-roots";
    Get "/physical/native-manifest"
        => physical_native_manifest, "physical.native_manifest", "physical ops",
            "/v1/ops/physical/native-manifest";
    Get "/physical/native-registry"
        => physical_native_registry, "physical.native_registry", "physical ops",
            "/v1/ops/physical/native-registry";
    Get "/physical/native-recovery"
        => physical_native_recovery, "physical.native_recovery", "physical ops",
            "/v1/ops/physical/native-recovery";
    Get "/physical/native-catalog"
        => physical_native_catalog, "physical.native_catalog", "physical ops",
            "/v1/ops/physical/native-catalog";
    Get "/physical/native-metadata-state"
        => physical_native_metadata_state, "physical.native_metadata_state", "physical ops",
            "/v1/ops/physical/native-metadata-state";
    Get "/physical/authority"
        => physical_authority, "physical.authority", "physical ops", "/v1/ops/physical/authority";
    Get "/physical/native-state"
        => physical_native_state, "physical.native_state", "physical ops",
            "/v1/ops/physical/native-state";
    Get "/physical/native-vector-artifacts"
        => physical_native_vector_artifacts, "physical.native_vector_artifacts", "physical ops",
            "/v1/ops/physical/native-vector-artifacts";
    Get "/physical/native-vector-artifacts/inspect"
        => physical_native_vector_artifacts_inspect, "physical.native_vector_artifacts.inspect", "physical ops",
            "/v1/ops/physical/native-vector-artifacts/inspect";
    Get "/physical/native-header/repair-policy"
        => physical_native_header_repair_policy, "physical.native_header.repair_policy", "physical ops",
            "/v1/ops/physical/native-header/repair-policy";
    Post "/physical/native-header/repair"
        => physical_native_header_repair, "physical.native_header.repair", "physical ops",
            "/v1/ops/physical/native-header/repair";
    Post "/physical/metadata/rebuild"
        => physical_metadata_rebuild, "physical.metadata.rebuild", "physical ops",
            "/v1/ops/physical/metadata/rebuild";
    Post "/physical/native-state/repair"
        => physical_native_state_repair, "physical.native_state.repair", "physical ops",
            "/v1/ops/physical/native-state/repair";
    Post "/physical/native-vector-artifacts/warmup"
        => physical_native_vector_artifacts_warmup, "physical.native_vector_artifacts.warmup", "physical ops",
            "/v1/ops/physical/native-vector-artifacts/warmup";
    Get "/collections/:collection/native-vector-artifacts/inspect"
        => physical_collections_vector_artifacts_inspect, "physical.collections.vector_artifacts.inspect", "physical ops",
            "/v1/ops/physical/collections/:collection/native-vector-artifacts/inspect";
    Post "/collections/:collection/native-vector-artifacts/warmup"
        => physical_collections_vector_artifacts_warmup, "physical.collections.vector_artifacts.warmup", "physical ops",
            "/v1/ops/physical/collections/:collection/native-vector-artifacts/warmup";
    Get "/manifest"
        => physical_manifest, "physical.manifest", "physical ops", "/v1/ops/physical/manifest";
    Get "/roots" => physical_roots, "physical.roots", "physical ops", "/v1/ops/physical/roots";
    Get "/snapshots"
        => physical_snapshots, "physical.snapshots", "physical ops", "/v1/ops/physical/snapshots";
    Get "/exports"
        => physical_exports, "physical.exports", "physical ops", "/v1/ops/physical/exports";
    Get "/indexes"
        => physical_indexes, "physical.indexes", "physical ops", "/v1/ops/physical/indexes";
    Get "/stats" => physical_stats, "physical.stats", "physical ops", "/v1/ops/physical/stats";
    Post "/checkpoint"
        => physical_checkpoint, "physical.checkpoint", "physical ops",
            "/v1/ops/physical/checkpoint";
    Post "/snapshot"
        => physical_snapshot_create, "physical.snapshot.create", "physical ops",
            "/v1/ops/physical/snapshots";
    Post "/export"
        => physical_export_create, "physical.export.create", "physical ops",
            "/v1/ops/physical/exports";
    Post "/indexes/rebuild"
        => physical_indexes_rebuild, "physical.indexes.rebuild", "physical ops",
            "/v1/ops/physical/indexes/rebuild";
    Post "/retention/apply"
        => physical_retention_apply, "physical.retention.apply", "physical ops",
            "/v1/ops/physical/retention/apply";
    Post "/maintenance"
        => physical_maintenance, "physical.maintenance", "physical ops",
            "/v1/ops/physical/maintenance";
    Get "/collections/:collection/indexes"
        => physical_collections_indexes, "physical.collections.indexes", "physical ops",
            "/v1/ops/physical/collections/:collection/indexes";
    Post "/collections/:collection/indexes/rebuild"
        => physical_collections_indexes_rebuild, "physical.collections.indexes.rebuild", "physical ops",
            "/v1/ops/physical/collections/:collection/indexes/rebuild";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(PHYSICAL_USER, PHYSICAL_ROUTES);
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn physical_metadata(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().physical_metadata() {
        Ok(metadata) => json_response(200, metadata.to_json_value()),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_header(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_header() {
        Ok(header) => json_response(
            200,
            crate::presentation::native_json::native_header_json(header),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_collection_roots(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_collection_roots() {
        Ok(roots) => json_response(
            200,
            crate::presentation::native_json::collection_roots_json(&roots),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_manifest(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_manifest_summary() {
        Ok(summary) => json_response(
            200,
            crate::presentation::native_json::native_manifest_summary_json(&summary),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_registry(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_registry_summary() {
        Ok(summary) => json_response(
            200,
            crate::presentation::ops_json::native_registry_summary_json(&summary),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_recovery(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_recovery_summary() {
        Ok(summary) => json_response(
            200,
            crate::presentation::native_state_json::native_recovery_summary_json(&summary),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_catalog(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_catalog_summary() {
        Ok(summary) => json_response(
            200,
            crate::presentation::native_state_json::native_catalog_summary_json(&summary),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_metadata_state(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(
        match server.native_use_cases().native_metadata_state_summary() {
            Ok(summary) => json_response(
                200,
                crate::presentation::native_state_json::native_metadata_state_summary_json(
                    &summary,
                ),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    )
}

fn physical_authority(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::ops_json::physical_authority_status_json(
            &server.native_use_cases().physical_authority_status(),
        ),
    ))
}

fn physical_native_state(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().native_physical_state() {
        Ok(state) => json_response(
            200,
            crate::presentation::native_state_json::native_physical_state_json(
                &state,
                crate::presentation::native_json::native_header_json,
                crate::presentation::native_json::collection_roots_json,
                crate::presentation::native_json::native_manifest_summary_json,
                crate::presentation::ops_json::native_registry_summary_json,
            ),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_vector_artifacts(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(
        match server.native_use_cases().native_vector_artifact_pages() {
            Ok(summaries) => json_response(
                200,
                crate::presentation::native_state_json::native_vector_artifact_pages_json(
                    &summaries,
                ),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    )
}

fn physical_native_vector_artifacts_inspect(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(match server.native_use_cases().inspect_vector_artifacts() {
        Ok(batch) => json_response(
            200,
            crate::presentation::native_state_json::native_vector_artifact_batch_json(&batch),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_native_header_repair_policy(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(
        match server.native_use_cases().native_header_repair_policy() {
            Ok(policy) => json_response(
                200,
                crate::presentation::native_json::repair_policy_json(&policy),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    )
}

fn physical_manifest(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(
        match server.native_use_cases().manifest_events_filtered(
            req.query.get("collection").map(String::as_str),
            req.query.get("kind").map(String::as_str),
            req.query
                .get("since_snapshot")
                .and_then(|value| value.parse::<u64>().ok()),
        ) {
            Ok(events) => json_response(
                200,
                crate::presentation::native_json::manifest_events_json(&events),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    )
}

fn physical_roots(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().collection_roots() {
        Ok(roots) => json_response(
            200,
            crate::presentation::native_json::collection_roots_json(&roots),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_snapshots(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().snapshots() {
        Ok(snapshots) => json_response(
            200,
            crate::presentation::native_json::snapshots_json(&snapshots),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_exports(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().exports() {
        Ok(exports) => json_response(
            200,
            crate::presentation::native_json::exports_json(&exports),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn physical_indexes(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::admin_json::indexes_json(&server.runtime.indexes()),
    ))
}

fn physical_stats(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::query_result_json::runtime_stats_json(
            &server.runtime.stats(),
        ),
    ))
}

/// `POST /checkpoint`. A scheduler's periodic checkpoint sends
/// `{"defer_read_collections": true}`: a large table a scan holds may then be
/// left for a later checkpoint instead of being copied with every writer
/// waiting (`RedDBRuntime::checkpoint_deferring_read_collections`). Without
/// it, as an operator, a backup or a snapshot asks, every change is published.
fn physical_checkpoint(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    // A body that is not JSON carries no flag and is ignored, as before the
    // flag existed: a scheduler that sent one keeps getting a checkpoint.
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
        return Some(match server.native_use_cases().checkpoint() {
            Ok(()) => json_ok("checkpoint completed"),
            Err(err) => json_error(500, err.to_string()),
        });
    }
    Some(
        match server.runtime.checkpoint_deferring_read_collections() {
            Ok(deferred) => {
                let mut object = crate::json::Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "message".to_string(),
                    JsonValue::String("checkpoint completed".to_string()),
                );
                // A store whose data file is snapshotted after every
                // checkpoint never defers: say so instead of an empty list.
                object.insert(
                    "deferral_available".to_string(),
                    JsonValue::Bool(deferred.is_some()),
                );
                object.insert(
                    "deferred_collections".to_string(),
                    JsonValue::Array(
                        deferred
                            .unwrap_or_default()
                            .into_iter()
                            .map(JsonValue::String)
                            .collect(),
                    ),
                );
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => json_error(500, err.to_string()),
        },
    )
}

fn physical_snapshot_create(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().create_snapshot() {
        Ok(snapshot) => json_response(
            200,
            crate::presentation::native_json::snapshot_descriptor_json(&snapshot),
        ),
        Err(err) => json_error(500, err.to_string()),
    })
}

fn physical_export_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_export(req.body.to_vec()))
}

fn physical_indexes_rebuild(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_rebuild_indexes(req.body.to_vec(), None))
}

fn physical_retention_apply(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().apply_retention_policy() {
        Ok(()) => json_ok("retention policy applied"),
        Err(err) => json_error(500, err.to_string()),
    })
}

fn physical_maintenance(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.native_use_cases().run_maintenance() {
        Ok(()) => json_ok("maintenance completed"),
        Err(err) => json_error(500, err.to_string()),
    })
}

fn physical_native_header_repair(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(
        match server
            .native_use_cases()
            .repair_native_header_from_metadata()
        {
            Ok(policy) => json_response(
                200,
                crate::presentation::native_json::repair_policy_json(&policy),
            ),
            Err(err) => json_error(500, err.to_string()),
        },
    )
}

fn physical_metadata_rebuild(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(
        match server
            .native_use_cases()
            .rebuild_physical_metadata_from_native_state()
        {
            Ok(true) => json_ok("physical metadata rebuilt from native state"),
            Ok(false) => json_error(409, "native state is not available for metadata rebuild"),
            Err(err) => json_error(500, err.to_string()),
        },
    )
}

fn physical_native_state_repair(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(
        match server
            .native_use_cases()
            .repair_native_physical_state_from_metadata()
        {
            Ok(true) => json_ok("native physical state republished from physical metadata"),
            Ok(false) => json_error(
                409,
                "native physical state repair is not available in this mode",
            ),
            Err(err) => json_error(500, err.to_string()),
        },
    )
}

fn physical_native_vector_artifacts_warmup(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(match server.native_use_cases().warmup_vector_artifacts() {
        Ok(batch) => json_response(
            200,
            crate::presentation::native_state_json::native_vector_artifact_batch_json(&batch),
        ),
        Err(err) => json_error(500, err.to_string()),
    })
}

fn physical_collections_vector_artifacts_inspect(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(
        match server
            .native_use_cases()
            .inspect_vector_artifact(InspectNativeArtifactInput {
                collection: collection.to_string(),
                artifact_kind: req.query.get("kind").cloned(),
            }) {
            Ok(artifact) => json_response(
                200,
                crate::presentation::native_state_json::native_vector_artifact_inspection_json(
                    &artifact,
                ),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    )
}

fn physical_collections_vector_artifacts_warmup(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(
        match server
            .native_use_cases()
            .warmup_vector_artifact(InspectNativeArtifactInput {
                collection: collection.to_string(),
                artifact_kind: req.query.get("kind").cloned(),
            }) {
            Ok(artifact) => json_response(
                200,
                crate::presentation::native_state_json::native_vector_artifact_inspection_json(
                    &artifact,
                ),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    )
}

fn physical_collections_indexes(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(json_response(
        200,
        crate::presentation::admin_json::indexes_json(
            &server.runtime
                .indexes_for_collection(collection),
        ),
    ))
}

fn physical_collections_indexes_rebuild(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(server.handle_rebuild_indexes(req.body.to_vec(), Some(collection)))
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
        runtime
            .execute_query("CREATE TABLE busy (id INTEGER PRIMARY KEY, score INTEGER)")
            .expect("create");
        for start in (0..20_000).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, {})", id % 7))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO busy (id, score) VALUES {values}"))
                .expect("load");
        }
        runtime.checkpoint().expect("baseline");
        runtime
            .execute_query("UPDATE busy SET score = score + 1 WHERE id < 100")
            .expect("change");
        runtime
    }

    /// The body is optional; the flag must be a boolean; a scan held across
    /// the flagged request leaves its table deferred and says so; a body that
    /// is not JSON is ignored, as before the flag existed.
    #[test]
    fn the_checkpoint_route_defers_a_scanned_table_only_when_asked() {
        let directory = tempfile::tempdir().expect("temporary store");
        let runtime = local_store(directory.path());
        let manager = runtime.db().store().get_collection("busy").expect("busy");
        let server = RedDBServer::new(runtime);

        let (status, body) = post(&server, r#"{"defer_read_collections": "yes"}"#);
        assert_eq!(status, 400, "{body}");

        // A scan of the table, held on a row of its base.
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

        // Without the flag, and with an empty body, every change is published.
        let (status, body) = post(&server, "");
        assert_eq!(status, 200, "{body}");
        assert!(!body.contains("deferred_collections"), "{body}");
        let (status, body) = post(&server, r#"{"defer_read_collections": true}"#);
        assert_eq!(status, 200, "{body}");
        assert!(body.contains(r#""deferred_collections":[]"#), "{body}");

        // A body that is not JSON: an ordinary checkpoint, as before.
        for unparsable in ["{not json", "checkpoint please"] {
            let (status, body) = post(&server, unparsable);
            assert_eq!(status, 200, "{unparsable}: {body}");
            assert!(body.contains("checkpoint completed"), "{body}");
            assert!(!body.contains("deferred_collections"), "{body}");
        }
    }

    /// A store whose data file is snapshotted after each checkpoint never
    /// defers, and the answer says deferral is not available.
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
