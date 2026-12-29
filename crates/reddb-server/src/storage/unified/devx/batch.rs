//! Batch Operations for High-Performance Bulk Inserts
//!
//! BatchBuilder for efficient multi-entity insertion.

use std::collections::HashMap;
use std::sync::Arc;

use super::super::{
    CrossRef, EntityData, EntityId, EntityKind, GraphNodeKind, Metadata, MetadataValue, NodeData,
    RefType, RowData, UnifiedEntity, UnifiedStore, VectorData,
};
use super::error::DevXError;
use super::{run_preprocessors, SharedPreprocessors};
use crate::storage::unified::devx::refs::{NodeRef, VectorRef};
use reddb_types::Value;

/// Batch operations for high-performance bulk inserts
pub struct BatchBuilder {
    runtime: Option<crate::runtime::WeakRuntime>,
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    nodes: Vec<(String, UnifiedEntity, HashMap<String, MetadataValue>)>,
    edges: Vec<(String, UnifiedEntity, HashMap<String, MetadataValue>)>,
    vectors: Vec<(String, UnifiedEntity, HashMap<String, MetadataValue>)>,
    rows: Vec<(String, UnifiedEntity, HashMap<String, MetadataValue>)>,
}

impl BatchBuilder {
    pub(crate) fn with_runtime(mut self, runtime: Option<crate::runtime::WeakRuntime>) -> Self {
        self.runtime = runtime;
        self
    }

    pub(crate) fn new(store: Arc<UnifiedStore>, preprocessors: SharedPreprocessors) -> Self {
        Self {
            runtime: None,
            store,
            preprocessors,
            nodes: Vec::new(),
            edges: Vec::new(),
            vectors: Vec::new(),
            rows: Vec::new(),
        }
    }

    /// Add a node to the batch
    pub fn add_node(
        mut self,
        collection: impl Into<String>,
        label: impl Into<String>,
        properties: HashMap<String, Value>,
        metadata: HashMap<String, MetadataValue>,
    ) -> Self {
        let collection = collection.into();
        let label_str = label.into();
        self = self.add_node_with_type(
            collection,
            label_str.clone(),
            label_str,
            properties,
            metadata,
        );
        self
    }

    /// Add a node with an explicit node type to the batch.
    pub fn add_node_with_type(
        mut self,
        collection: impl Into<String>,
        label: impl Into<String>,
        node_type: impl Into<String>,
        properties: HashMap<String, Value>,
        metadata: HashMap<String, MetadataValue>,
    ) -> Self {
        let collection = collection.into();
        let label_str = label.into();
        let id = self.store.next_entity_id();

        let kind = EntityKind::GraphNode(Box::new(GraphNodeKind {
            label: label_str.clone(),
            node_type: node_type.into(),
        }));

        let entity = UnifiedEntity::new(
            id,
            kind,
            EntityData::Node(Box::new(NodeData::with_properties(properties))),
        );
        self.nodes.push((collection, entity, metadata));
        self
    }

    /// Add an edge to the batch.
    pub fn add_edge(
        mut self,
        collection: impl Into<String>,
        label: impl Into<String>,
        from: EntityId,
        to: EntityId,
        weight: f32,
        properties: HashMap<String, Value>,
        metadata: HashMap<String, MetadataValue>,
    ) -> Self {
        let collection = collection.into();
        let id = self.store.next_entity_id();
        let kind = EntityKind::GraphEdge(Box::new(super::super::GraphEdgeKind {
            label: label.into(),
            from_node: from.0.to_string(),
            to_node: to.0.to_string(),
            weight: (weight * 1000.0) as u32,
        }));
        let mut edge_data = super::super::EdgeData::new(weight);
        edge_data.properties = properties;
        let mut entity = UnifiedEntity::new(id, kind, EntityData::Edge(Box::new(edge_data)));
        entity.add_cross_ref(CrossRef::new(
            id,
            from,
            collection.clone(),
            RefType::DerivesFrom,
        ));
        entity.add_cross_ref(CrossRef::new(
            id,
            to,
            collection.clone(),
            RefType::RelatedTo,
        ));
        self.edges.push((collection, entity, metadata));
        self
    }

    /// Add a vector to the batch
    pub fn add_vector(
        mut self,
        collection: impl Into<String>,
        dense: Vec<f32>,
        content: Option<String>,
        metadata: HashMap<String, MetadataValue>,
    ) -> Self {
        let collection = collection.into();

        let id = self.store.next_entity_id();

        let kind = EntityKind::Vector {
            collection: collection.clone(),
        };

        let mut vec_data = VectorData::new(dense);
        vec_data.content = content;

        let entity = UnifiedEntity::new(id, kind, EntityData::Vector(Box::new(vec_data)));
        self.vectors.push((collection, entity, metadata));
        self
    }

    /// Add a table row to the batch.
    pub fn add_row(
        mut self,
        collection: impl Into<String>,
        fields: Vec<(String, Value)>,
        metadata: HashMap<String, MetadataValue>,
        node_links: Vec<NodeRef>,
        vector_links: Vec<VectorRef>,
    ) -> Self {
        let collection = collection.into();
        let id = self.store.next_entity_id();
        let kind = EntityKind::TableRow {
            table: Arc::from(collection.as_str()),
            row_id: 0,
        };

        let mut row = RowData::new(fields.iter().map(|(_, value)| value.clone()).collect());
        row.named = Some(Box::new(fields.into_iter().collect()));
        let mut entity = UnifiedEntity::new(id, kind, EntityData::Row(row));
        for node_ref in node_links {
            entity.add_cross_ref(CrossRef::new(
                id,
                node_ref.node_id,
                node_ref.collection,
                RefType::RowToNode,
            ));
        }
        for vector_ref in vector_links {
            entity.add_cross_ref(CrossRef::new(
                id,
                vector_ref.vector_id,
                vector_ref.collection,
                RefType::RowToVector,
            ));
        }

        self.rows.push((collection, entity, metadata));
        self
    }

    /// Stamp graph entities before their first storage and WAL publication.
    pub(crate) fn with_graph_xmin(mut self, xmin: Option<u64>) -> Self {
        if let Some(xmin) = xmin {
            for (_, entity, _) in self.nodes.iter_mut().chain(self.edges.iter_mut()) {
                entity.set_xmin(xmin);
            }
        }
        self
    }

    pub(crate) fn with_graph_branch(mut self, branch: Option<u64>) -> Self {
        if let Some(epoch) = branch {
            for (_, entity, _) in self.nodes.iter_mut().chain(self.edges.iter_mut()) {
                entity.set_branch_origin(epoch);
            }
        }
        self
    }

    /// Execute the batch
    pub fn execute(mut self) -> Result<BatchResult, DevXError> {
        let runtime = self.runtime.as_ref().and_then(|runtime| runtime.upgrade());
        let store = self.store.clone();
        let _publication = runtime
            .as_ref()
            .map(|_| store.vault_publication_lock.lock());
        if let Some(runtime) = runtime.as_ref() {
            let mut guarded = false;
            for (collection, entity, _) in self.nodes.iter_mut().chain(self.edges.iter_mut()) {
                if let Some(epoch) = runtime
                    .vcs_writer_epoch(collection)
                    .map_err(|error| DevXError::Storage(error.to_string()))?
                {
                    entity.set_branch_origin(epoch);
                    guarded = true;
                }
                guarded |= runtime.needs_constraint_publication(collection);
            }
            if guarded {
                return runtime
                    .with_versioned_graph_insert(|| {
                        let mut transaction = None;
                        for (collection, ..) in self.nodes.iter().chain(&self.edges) {
                            transaction = runtime.write_xid(collection);
                        }
                        self.with_graph_xmin(transaction.or_else(|| runtime.graph_insert_xid()))
                            .execute_inner()
                            .map_err(crate::RedDBError::from)
                    })
                    .map_err(|error| DevXError::Storage(error.to_string()));
            }
        }
        self.execute_inner()
    }

    fn execute_inner(mut self) -> Result<BatchResult, DevXError> {
        // Admission is over the complete projected graph, before the first chunk.
        for (_, entity, _) in self.nodes.iter_mut().chain(self.edges.iter_mut()) {
            run_preprocessors(&self.preprocessors, entity)?;
        }
        if let Some(runtime) = self.runtime.as_ref().and_then(|runtime| runtime.upgrade()) {
            let mut collections: HashMap<&str, Vec<&UnifiedEntity>> = HashMap::new();
            for (collection, entity, _) in self.nodes.iter().chain(self.edges.iter()) {
                collections.entry(collection).or_default().push(entity);
            }
            for (collection, entities) in collections {
                runtime
                    .validate_entity_changes(collection, &entities, &[])
                    .map_err(|error| DevXError::Validation(error.to_string()))?;
            }
        }
        let mut inserted_nodes = Vec::new();
        let mut inserted_edges = Vec::new();
        let mut inserted_vectors = Vec::new();
        let mut inserted_rows = Vec::new();

        // Insert nodes
        let mut nodes = self.nodes.into_iter().peekable();
        while let Some((collection, first_entity, first_metadata)) = nodes.next() {
            let mut entities = Vec::new();
            let mut metadata_items = Vec::new();
            entities.push(first_entity);
            metadata_items.push(first_metadata);

            while let Some((next_collection, _, _)) = nodes.peek() {
                if next_collection != &collection {
                    break;
                }
                let (_, entity, metadata) = nodes.next().expect("peeked node missing");
                entities.push(entity);
                metadata_items.push(metadata);
            }

            let ids = self
                .store
                .bulk_insert(&collection, entities)
                .map_err(|err| DevXError::Storage(format!("{err:?}")))?;

            for (id, metadata) in ids.iter().zip(metadata_items) {
                if !metadata.is_empty() {
                    let _ =
                        self.store
                            .set_metadata(&collection, *id, Metadata::with_fields(metadata));
                }
                if self
                    .store
                    .context_index()
                    .is_collection_enabled(&collection)
                {
                    if let Some(entity) = self.store.get(&collection, *id) {
                        self.store
                            .context_index()
                            .index_entity(&collection, &entity);
                    }
                }
                inserted_nodes.push(*id);
            }
        }

        // Insert vectors
        for (collection, mut entity, metadata) in self.vectors {
            let id = entity.id;
            run_preprocessors(&self.preprocessors, &mut entity)?;
            if self.store.insert_auto(&collection, entity).is_ok() {
                if !metadata.is_empty() {
                    let _ =
                        self.store
                            .set_metadata(&collection, id, Metadata::with_fields(metadata));
                }
                inserted_vectors.push(id);
            }
        }

        // Insert edges
        let mut edges = self.edges.into_iter().peekable();
        while let Some((collection, first_entity, first_metadata)) = edges.next() {
            let mut entities = Vec::new();
            let mut metadata_items = Vec::new();
            entities.push(first_entity);
            metadata_items.push(first_metadata);

            while let Some((next_collection, _, _)) = edges.peek() {
                if next_collection != &collection {
                    break;
                }
                let (_, entity, metadata) = edges.next().expect("peeked edge missing");
                entities.push(entity);
                metadata_items.push(metadata);
            }

            let ids = self
                .store
                .bulk_insert(&collection, entities)
                .map_err(|err| DevXError::Storage(format!("{err:?}")))?;

            for (id, metadata) in ids.iter().zip(metadata_items) {
                if !metadata.is_empty() {
                    let _ =
                        self.store
                            .set_metadata(&collection, *id, Metadata::with_fields(metadata));
                }
                if let Some(entity) = self.store.get(&collection, *id) {
                    self.store
                        .context_index()
                        .index_entity(&collection, &entity);
                    let _ = self.store.index_cross_refs(&entity, &collection);
                }
                inserted_edges.push(*id);
            }
        }

        // Insert rows. Keep them on the same physical bulk-insert path used by
        // other frontends, while still running preprocessors and post-insert
        // metadata/context/cross-ref maintenance exactly once per row.
        let mut rows = self.rows.into_iter().peekable();
        while let Some((collection, mut first_entity, first_metadata)) = rows.next() {
            let mut entities = Vec::new();
            let mut metadata_items = Vec::new();
            run_preprocessors(&self.preprocessors, &mut first_entity)?;
            entities.push(first_entity);
            metadata_items.push(first_metadata);

            while let Some((next_collection, _, _)) = rows.peek() {
                if next_collection != &collection {
                    break;
                }
                let (_, mut entity, metadata) = rows.next().expect("peeked row missing");
                run_preprocessors(&self.preprocessors, &mut entity)?;
                entities.push(entity);
                metadata_items.push(metadata);
            }

            let ids = self
                .store
                .bulk_insert(&collection, entities)
                .map_err(|err| DevXError::Storage(format!("{err:?}")))?;

            for (id, metadata) in ids.iter().zip(metadata_items) {
                if !metadata.is_empty() {
                    let _ =
                        self.store
                            .set_metadata(&collection, *id, Metadata::with_fields(metadata));
                }
                if let Some(entity) = self.store.get(&collection, *id) {
                    self.store
                        .context_index()
                        .index_entity(&collection, &entity);
                    let _ = self.store.index_cross_refs(&entity, &collection);
                }
                inserted_rows.push(*id);
            }
        }

        Ok(BatchResult {
            nodes: inserted_nodes,
            edges: inserted_edges,
            vectors: inserted_vectors,
            rows: inserted_rows,
        })
    }
}

/// Result of batch operations
#[derive(Debug)]
pub struct BatchResult {
    pub nodes: Vec<EntityId>,
    pub edges: Vec<EntityId>,
    pub vectors: Vec<EntityId>,
    pub rows: Vec<EntityId>,
}

impl BatchResult {
    pub fn total(&self) -> usize {
        self.nodes.len() + self.edges.len() + self.vectors.len() + self.rows.len()
    }
}
