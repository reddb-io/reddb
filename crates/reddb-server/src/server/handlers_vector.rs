use super::transport::{json_response, HttpResponse};
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};
use crate::runtime::execution_context::{
    entity_visible_under_current_snapshot, CurrentSnapshotGuard,
};
use crate::runtime::masking::{mask_entity_owned, ActiveMaskingGuard};
use crate::runtime::rls_injection::{admitted, entity_passes_rls_action};
use crate::runtime::RedDBRuntime;
use crate::storage::engine::clustering;
use crate::storage::unified::{MetadataValue, RefType};
use reddb_rql::ast::PolicyAction;
use reddb_types::Value;

struct ClusterVectorItem {
    entity_id: u64,
    vector: Vec<f32>,
    linked_row_id: Option<u64>,
    linked_row_collection: Option<String>,
    content: Option<String>,
}

pub(crate) fn handle_vector_cluster(runtime: &RedDBRuntime, body: Vec<u8>) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let obj = match &body {
        JsonValue::Object(o) => o,
        _ => return json_response(400, err("provide collection, field, and algorithm")),
    };

    let collection = str_field(obj, "collection").unwrap_or_default();
    let field = str_field(obj, "field").unwrap_or_else(|| "embedding".to_string());
    let algorithm = str_field(obj, "algorithm").unwrap_or_else(|| "kmeans".to_string());

    // Read as the caller: collection privilege, row policies, masking and
    // snapshot visibility all apply before a vector is used or returned.
    if let Err(error) = runtime.check_collection_privilege(PolicyAction::Select, &collection) {
        return json_response(403, err(&error.to_string()));
    }
    let denied = match runtime.check_whole_rows(&collection) {
        Ok(denied) => denied,
        Err(error) => return json_response(403, err(&error.to_string())),
    };
    let mut refused = None;
    let _masking = ActiveMaskingGuard::enter(runtime);
    let (snapshot, _retention) = match runtime.native_read_snapshot() {
        Ok(read) => read,
        Err(error) => return json_response(500, err(&error.to_string())),
    };
    let _snapshot = CurrentSnapshotGuard::install(snapshot.clone());
    let _row_policies = match runtime.prepare_entity_policies(&collection, &[PolicyAction::Select])
    {
        Ok(scope) => scope,
        Err(error) => return json_response(403, err(&error.to_string())),
    };

    let store = runtime.db().store();
    let manager = match store.get_collection(&collection) {
        Some(m) => m,
        None => return json_response(404, err(&format!("collection '{}' not found", collection))),
    };

    let schema = manager.column_schema();
    let masked = crate::runtime::masking::active_plan_for_table(&collection).is_some();
    let mut vectors: Vec<ClusterVectorItem> = Vec::new();
    let mut collect_entity =
        |entity: &crate::storage::UnifiedEntity,
         preloaded_metadata: Option<Option<&crate::storage::Metadata>>| {
            if !entity_visible_under_current_snapshot(entity)
                || !admitted(entity_passes_rls_action(
                    runtime,
                    &collection,
                    PolicyAction::Select,
                    entity,
                ))
            {
                return;
            }
            if let Some(denied) = &denied {
                let schema = schema.as_deref().map(Vec::as_slice);
                refused = refused.take().or(denied.check_entity(entity, schema).err());
            }
            let masked_entity = masked.then(|| {
                mask_entity_owned(
                    &collection,
                    entity.clone(),
                    schema.as_deref().map(Vec::as_slice),
                )
            });
            let entity = masked_entity.as_ref().unwrap_or(entity);
            let linked_row_from_refs = entity
                .cross_refs()
                .iter()
                .find(|cross_ref| matches!(cross_ref.ref_type, RefType::VectorToRow))
                .map(|cross_ref| (cross_ref.target.raw(), cross_ref.target_collection.clone()));
            let loaded_metadata;
            let metadata = match preloaded_metadata {
                Some(metadata) => metadata,
                None => {
                    loaded_metadata = store
                        .try_get_metadata(&collection, entity.id, usize::MAX)
                        .ok()
                        .flatten();
                    loaded_metadata.as_ref()
                }
            };
            let linked_row_from_metadata = metadata.and_then(|metadata| {
                match (
                    metadata.get("_source_row_id"),
                    metadata.get("_source_collection"),
                ) {
                    (Some(MetadataValue::Int(row_id)), Some(MetadataValue::String(collection)))
                        if *row_id >= 0 =>
                    {
                        Some((*row_id as u64, collection.clone()))
                    }
                    (
                        Some(MetadataValue::Timestamp(row_id)),
                        Some(MetadataValue::String(collection)),
                    ) => Some((*row_id, collection.clone())),
                    _ => None,
                }
            });
            let linked_row = linked_row_from_refs.or(linked_row_from_metadata);

            if let Some(vector) = entity.data.as_vector() {
                if !vector.dense.is_empty() {
                    let (linked_row_id, linked_row_collection) = linked_row
                        .map(|(row_id, collection)| (Some(row_id), Some(collection)))
                        .unwrap_or((None, None));
                    vectors.push(ClusterVectorItem {
                        entity_id: entity.id.raw(),
                        vector: vector.dense.clone(),
                        linked_row_id,
                        linked_row_collection,
                        content: vector.content.clone(),
                    });
                    return;
                }
            }

            let id = entity.id.raw();
            // Try embeddings first
            {
                let embs = entity.embeddings();
                if let Some(emb) = embs.first() {
                    vectors.push(ClusterVectorItem {
                        entity_id: id,
                        vector: emb.vector.clone(),
                        linked_row_id: None,
                        linked_row_collection: None,
                        content: None,
                    });
                    return;
                }
            }
            // Try field from row data
            if let Some(row) = entity.data.as_row() {
                if let Some(Value::Vector(v)) = row.get_field(&field) {
                    vectors.push(ClusterVectorItem {
                        entity_id: id,
                        vector: v.clone(),
                        linked_row_id: None,
                        linked_row_collection: None,
                        content: None,
                    });
                }
            }
        };

    let cold_cursor = {
        let _publication = store.vault_publication_lock.lock();
        manager.try_paged_entity_cursor(Some(snapshot.clone()))
    };
    match cold_cursor {
        Ok(Some(cursor)) => {
            for record in cursor {
                match record {
                    Ok((entity, metadata)) => {
                        collect_entity(&entity, Some(metadata.as_ref()));
                    }
                    Err(error) => {
                        return json_response(
                            500,
                            err(&format!("failed to read paged vector entity: {error}")),
                        );
                    }
                }
            }
        }
        Ok(None) => {
            manager.resident_rows().each(|entity| {
                collect_entity(entity, None);
                true
            });
        }
        Err(error) => {
            return json_response(
                500,
                err(&format!("failed to open paged vector cursor: {error}")),
            );
        }
    }
    if let Some(error) = refused {
        return json_response(403, err(&error.to_string()));
    }

    if vectors.is_empty() {
        return json_response(400, err("no vectors found in collection"));
    }

    let vecs: Vec<Vec<f32>> = vectors.iter().map(|item| item.vector.clone()).collect();

    let result = match algorithm.as_str() {
        "dbscan" => {
            let eps = num_field(obj, "eps").unwrap_or(0.5) as f32;
            let min_points = num_field(obj, "min_points").unwrap_or(3.0) as usize;
            clustering::dbscan(&vecs, eps, min_points)
        }
        _ => {
            let k = num_field(obj, "k").unwrap_or(5.0) as usize;
            let max_iter = num_field(obj, "max_iterations").unwrap_or(100.0) as usize;
            clustering::kmeans(&vecs, k, max_iter, 0.001)
        }
    };

    // Build response
    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("algorithm".to_string(), JsonValue::String(algorithm));
    out.insert("k".to_string(), JsonValue::Number(result.k as f64));
    out.insert(
        "iterations".to_string(),
        JsonValue::Number(result.iterations as f64),
    );
    out.insert("converged".to_string(), JsonValue::Bool(result.converged));
    out.insert(
        "cluster_sizes".to_string(),
        JsonValue::Array(
            result
                .cluster_sizes
                .iter()
                .map(|&s| JsonValue::Number(s as f64))
                .collect(),
        ),
    );

    // Entity assignments
    let assignments: Vec<JsonValue> = vectors
        .iter()
        .zip(result.assignments.iter())
        .map(|(item, &cluster_id)| {
            let mut assignment = Map::new();
            assignment.insert(
                "entity_id".to_string(),
                JsonValue::Number(item.entity_id as f64),
            );
            assignment.insert(
                "cluster_id".to_string(),
                JsonValue::Number(cluster_id as f64),
            );
            if let Some(linked_row_id) = item.linked_row_id {
                assignment.insert(
                    "linked_row_id".to_string(),
                    JsonValue::Number(linked_row_id as f64),
                );
            }
            if let Some(linked_row_collection) = &item.linked_row_collection {
                assignment.insert(
                    "linked_row_collection".to_string(),
                    JsonValue::String(linked_row_collection.clone()),
                );
            }
            if let Some(content) = &item.content {
                assignment.insert("content".to_string(), JsonValue::String(content.clone()));
            }
            JsonValue::Object(assignment)
        })
        .collect();

    out.insert("assignments".to_string(), JsonValue::Array(assignments));
    out.insert(
        "total_vectors".to_string(),
        JsonValue::Number(vectors.len() as f64),
    );

    json_response(200, JsonValue::Object(out))
}

fn str_field(obj: &Map<std::string::String, JsonValue>, key: &str) -> Option<String> {
    obj.get(key).and_then(|v| match v {
        JsonValue::String(s) => Some(s.clone()),
        _ => None,
    })
}

fn num_field(obj: &Map<std::string::String, JsonValue>, key: &str) -> Option<f64> {
    obj.get(key).and_then(|v| match v {
        JsonValue::Integer(n) => Some(*n as f64),
        JsonValue::Number(n) => Some(*n),
        _ => None,
    })
}

fn err(msg: &str) -> JsonValue {
    let mut obj = Map::<std::string::String, JsonValue>::new();
    obj.insert("ok".to_string(), JsonValue::Bool(false));
    obj.insert("error".to_string(), JsonValue::String(msg.to_string()));
    JsonValue::Object(obj)
}

#[cfg(test)]
mod b50_tests {
    use super::*;
    use crate::api::RedDBOptions;

    #[test]
    fn b50_vector_cluster_preserves_cold_vectors_and_linked_row_metadata() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b50_cluster.rdb");
        let open_opts = || {
            let mut opts = RedDBOptions::persistent(&path).with_memory_budget(64 * 1024 * 1024);
            opts.bounded_disk_residency = true;
            opts
        };

        {
            let rt = RedDBRuntime::with_options(open_opts()).expect("open");
            for sql in [
                "CREATE VECTOR cluster_vecs DIM 2 METRIC cosine",
                "INSERT INTO cluster_vecs VECTOR (dense, content) VALUES ([1.0, 0.0], 'item-a') \
                 WITH METADATA (_source_row_id=11, _source_collection='items')",
                "INSERT INTO cluster_vecs VECTOR (dense, content) VALUES ([0.8, 0.6], 'item-b') \
                 WITH METADATA (_source_row_id=42, _source_collection='items')",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            rt.checkpoint().expect("checkpoint");
        }

        let rt = RedDBRuntime::with_options(open_opts()).expect("reopen");
        assert!(
            rt.db()
                .store()
                .get_collection("cluster_vecs")
                .expect("collection")
                .has_backing(),
            "cluster_vecs must be cold-backed after reopen"
        );

        let body = br#"{"collection":"cluster_vecs","algorithm":"kmeans","k":2}"#.to_vec();
        let resp = handle_vector_cluster(&rt, body);
        assert_eq!(resp.status, 200, "cold vector cluster must return 200");
        let json: JsonValue = json_from_slice(&resp.body).expect("valid cluster json");
        assert_eq!(
            json.get("total_vectors").and_then(|v| v.as_f64()),
            Some(2.0)
        );
        let assignments = json
            .get("assignments")
            .and_then(|v| v.as_array())
            .expect("assignments array");
        assert!(
            assignments.iter().any(|a| {
                a.get("content").and_then(|v| v.as_str()) == Some("item-b")
                    && a.get("linked_row_id").and_then(|v| v.as_f64()) == Some(42.0)
                    && a.get("linked_row_collection").and_then(|v| v.as_str()) == Some("items")
            }),
            "cold vector cluster must preserve linked_row metadata from paged backing: {json}"
        );
    }
}
