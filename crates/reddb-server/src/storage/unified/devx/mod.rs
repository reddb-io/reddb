mod batch;
mod builders;
mod conversions;
mod error;
mod helpers;
mod query;
mod reddb;
pub(crate) mod refs;
mod types;

use std::sync::{Arc, RwLock};

use crate::storage::unified::entity::UnifiedEntity;

pub trait Preprocessor: Send + Sync {
    fn process(&self, entity: &mut UnifiedEntity);
    fn name(&self) -> &str {
        "unnamed"
    }
}

pub(crate) type SharedPreprocessors = Arc<RwLock<Vec<Arc<dyn Preprocessor>>>>;

pub(crate) fn run_preprocessors(
    preprocessors: &SharedPreprocessors,
    entity: &mut UnifiedEntity,
) -> Result<(), error::DevXError> {
    let preprocessors = preprocessors.read().map_err(|_| {
        error::DevXError::Storage("preprocessor registry lock poisoned".to_string())
    })?;

    for preprocessor in preprocessors.iter() {
        preprocessor.process(entity);
    }

    Ok(())
}

#[derive(Debug, Clone)]
pub struct IndexConfig {
    pub hnsw_enabled: bool,
    pub hnsw_m: usize,
    pub hnsw_ef_construction: usize,
    pub btree_enabled: bool,
    pub inverted_index_enabled: bool,
}

impl Default for IndexConfig {
    fn default() -> Self {
        Self {
            hnsw_enabled: true,
            hnsw_m: 16,
            hnsw_ef_construction: 200,
            btree_enabled: true,
            inverted_index_enabled: true,
        }
    }
}

pub use batch::{BatchBuilder, BatchResult};
pub use builders::{
    DocumentBuilder, EdgeBuilder, KvBuilder, NodeBuilder, RowBuilder, VectorBuilder,
};
pub use error::DevXError;
pub use helpers::cosine_similarity;
pub use query::{
    ExpandedEntity, MetadataFilter, PropertyFilter, QueryBuilder, QueryResult, QueryResultItem,
};
pub use reddb::{
    NativeHeaderRepairPolicy, NativeVectorArtifactBatchInspection, NativeVectorArtifactInspection,
    PhysicalAuthorityStatus, RedDB,
};
pub use refs::{AnyRef, NodeRef, TableRef, VectorRef};
pub use types::{LinkedEntity, SimilarResult};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use crate::storage::unified::EntityData;
    use reddb_types::Value;

    struct TestPreprocessor;

    impl Preprocessor for TestPreprocessor {
        fn process(&self, entity: &mut UnifiedEntity) {
            match &mut entity.data {
                EntityData::Node(node) => {
                    node.set("preprocessed", Value::Boolean(true));
                }
                EntityData::Row(row) => {
                    if let Some(named) = row.named.as_mut() {
                        named.insert("status".to_string(), Value::text("normalized".to_string()));
                    }
                }
                _ => {}
            }
        }

        fn name(&self) -> &str {
            "test-preprocessor"
        }
    }

    #[test]
    fn test_create_node() {
        let db = RedDB::new();

        let host = db
            .node("hosts", "Host")
            .property("ip", "192.168.1.1")
            .property("os", "Linux")
            .metadata("scan_time", 1234567890i64)
            .save();

        assert!(host.is_ok());
    }

    #[test]
    fn test_create_edge() {
        let db = RedDB::new();

        let host_a = db
            .node("hosts", "Host")
            .property("ip", "10.0.0.1")
            .save()
            .unwrap();
        let host_b = db
            .node("hosts", "Host")
            .property("ip", "10.0.0.2")
            .save()
            .unwrap();

        let edge = db
            .edge("connections", "CONNECTS_TO")
            .from(host_a)
            .to(host_b)
            .weight(0.95)
            .property("protocol", "TCP")
            .save();

        assert!(edge.is_ok());
    }

    #[test]
    fn test_create_vector() {
        let db = RedDB::new();

        let vec = db
            .vector("embeddings")
            .dense(vec![0.1, 0.2, 0.3])
            .content("Test content")
            .metadata("source", "test")
            .save();

        assert!(vec.is_ok());
    }

    #[test]
    fn test_query_builder() {
        let db = RedDB::new();

        let _ = db
            .node("hosts", "Host")
            .property("ip", "192.168.1.1")
            .property("os", "Linux")
            .embedding("desc", vec![0.1, 0.2, 0.3])
            .save();

        let results = db
            .query()
            .collection("hosts")
            .where_prop("os", "Linux")
            .limit(10)
            .execute();

        assert!(results.is_ok());
    }

    #[test]
    fn test_table_ref_metadata() {
        let db = RedDB::new();

        let host = db
            .node("hosts", "Host")
            .property("ip", "192.168.1.1")
            .link_to_table("scan_result", db.table_ref("scans", 42))
            .save();

        assert!(host.is_ok());
    }

    #[test]
    fn test_preprocessor_runs_for_row_save() {
        let mut db = RedDB::new();
        db.add_preprocessor(Box::new(TestPreprocessor));

        let row_id = db
            .row("scans", vec![("status", Value::text("raw".to_string()))])
            .save()
            .expect("row save should succeed");

        let entity = db.get(row_id).expect("saved row should be retrievable");
        match entity.data {
            EntityData::Row(row) => {
                assert_eq!(
                    row.get_field("status"),
                    Some(&Value::text("normalized".to_string()))
                );
            }
            other => panic!("expected row entity, got {other:?}"),
        }
    }

    #[test]
    fn test_preprocessor_runs_for_batch_node_insert() {
        let mut db = RedDB::new();
        db.add_preprocessor(Box::new(TestPreprocessor));

        let mut properties = HashMap::new();
        properties.insert("ip".to_string(), Value::text("10.0.0.1".to_string()));

        let batch = db
            .batch()
            .add_node("hosts", "Host", properties, HashMap::new())
            .execute()
            .expect("batch execution should succeed");

        let entity = db
            .get(batch.nodes[0])
            .expect("batch-inserted node should be retrievable");
        match entity.data {
            EntityData::Node(node) => {
                assert_eq!(node.get("preprocessed"), Some(&Value::Boolean(true)));
            }
            other => panic!("expected node entity, got {other:?}"),
        }
    }
}
