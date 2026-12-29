use std::collections::HashMap;
use std::sync::Arc;

use super::super::{
    CrossRef, EdgeData, EntityData, EntityId, EntityKind, GraphEdgeKind, GraphNodeKind, Metadata,
    MetadataValue, NodeData, RefType, RowData, UnifiedEntity, UnifiedStore, VectorData,
};
use super::error::DevXError;
use super::refs::{NodeRef, TableRef, VectorRef};
use super::{run_preprocessors, SharedPreprocessors};
use crate::json::{to_vec as json_to_vec, Value as JsonValue};
use reddb_types::Value;

pub struct NodeBuilder {
    runtime: Option<crate::runtime::WeakRuntime>,
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    collection: String,
    label: String,
    node_type: String,
    properties: HashMap<String, Value>,
    metadata: HashMap<String, MetadataValue>,
    embeddings: Vec<(String, Vec<f32>, String)>,
    links: Vec<LinkedEdge>,
    cross_links: Vec<(EntityId, String, RefType)>,
    id: Option<EntityId>,
}

struct LinkedEdge {
    target: EntityId,
    label: String,
    weight: f32,
    properties: HashMap<String, Value>,
    metadata: HashMap<String, MetadataValue>,
}

impl NodeBuilder {
    pub(crate) fn with_runtime(mut self, runtime: Option<crate::runtime::WeakRuntime>) -> Self {
        self.runtime = runtime;
        self
    }

    pub(crate) fn new(
        store: Arc<UnifiedStore>,
        preprocessors: SharedPreprocessors,
        collection: impl Into<String>,
        label: impl Into<String>,
    ) -> Self {
        let label_str = label.into();
        Self {
            runtime: None,
            store,
            preprocessors,
            collection: collection.into(),
            label: label_str.clone(),
            node_type: label_str,
            properties: HashMap::new(),
            metadata: HashMap::new(),
            embeddings: Vec::new(),
            links: Vec::new(),
            cross_links: Vec::new(),
            id: None,
        }
    }

    pub(crate) fn id(mut self, id: EntityId) -> Self {
        self.id = Some(id);
        self
    }

    pub fn node_type(mut self, node_type: impl Into<String>) -> Self {
        self.node_type = node_type.into();
        self
    }

    pub fn property(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    pub fn properties(
        mut self,
        props: impl IntoIterator<Item = (impl Into<String>, impl Into<Value>)>,
    ) -> Self {
        for (k, v) in props {
            self.properties.insert(k.into(), v.into());
        }
        self
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn link_to_table(mut self, key: impl Into<String>, table_ref: TableRef) -> Self {
        self.metadata.insert(key.into(), table_ref.to_metadata());
        self.cross_links.push((
            EntityId::new(table_ref.row_id),
            table_ref.table.clone(),
            RefType::NodeToRow,
        ));
        self
    }

    pub fn link_to_node(mut self, key: impl Into<String>, node_ref: NodeRef) -> Self {
        self.metadata.insert(key.into(), node_ref.to_metadata());
        self
    }

    pub fn embedding(mut self, name: impl Into<String>, vector: Vec<f32>) -> Self {
        self.embeddings
            .push((name.into(), vector, "default".to_string()));
        self
    }

    pub fn embedding_with_model(
        mut self,
        name: impl Into<String>,
        vector: Vec<f32>,
        model: impl Into<String>,
    ) -> Self {
        self.embeddings.push((name.into(), vector, model.into()));
        self
    }

    pub fn link_to(self, target: EntityId, edge_label: impl Into<String>) -> Self {
        self.link_to_weighted(target, edge_label, 1.0)
    }

    pub fn link_to_weighted(
        self,
        target: EntityId,
        edge_label: impl Into<String>,
        weight: f32,
    ) -> Self {
        self.link_to_with(target, edge_label, weight, Vec::new(), Vec::new())
    }

    pub(crate) fn link_to_with(
        mut self,
        target: EntityId,
        edge_label: impl Into<String>,
        weight: f32,
        properties: Vec<(String, Value)>,
        metadata: Vec<(String, MetadataValue)>,
    ) -> Self {
        self.links.push(LinkedEdge {
            target,
            label: edge_label.into(),
            weight,
            properties: properties.into_iter().collect(),
            metadata: metadata.into_iter().collect(),
        });
        self
    }

    pub fn save(self) -> Result<EntityId, DevXError> {
        self.save_with_xmin(None)
    }

    pub(crate) fn save_with_xmin(self, xmin: Option<u64>) -> Result<EntityId, DevXError> {
        self.save_with_mvcc(xmin, None)
    }

    pub(crate) fn save_with_mvcc(
        self,
        xmin: Option<u64>,
        branch: Option<u64>,
    ) -> Result<EntityId, DevXError> {
        let runtime = self.runtime.as_ref().and_then(|runtime| runtime.upgrade());
        let store = self.store.clone();
        let _publication = runtime
            .as_ref()
            .map(|_| store.vault_publication_lock.lock());
        if let Some(runtime) = runtime.as_ref() {
            if runtime
                .vcs_is_versioned(&self.collection)
                .map_err(|error| DevXError::Storage(error.to_string()))?
                || runtime.needs_constraint_publication(&self.collection)
            {
                let branch = runtime
                    .vcs_writer_epoch(&self.collection)
                    .map_err(|error| DevXError::Storage(error.to_string()))?;
                return runtime
                    .with_versioned_graph_insert(|| {
                        let xmin = runtime
                            .write_xid(&self.collection)
                            .or_else(|| runtime.graph_insert_xid());
                        self.save_inner(xmin, branch)
                            .map_err(crate::RedDBError::from)
                    })
                    .map_err(|error| DevXError::Storage(error.to_string()));
            }
        }
        self.save_inner(xmin, branch)
    }

    fn save_inner(self, xmin: Option<u64>, branch: Option<u64>) -> Result<EntityId, DevXError> {
        let kind = EntityKind::GraphNode(Box::new(GraphNodeKind {
            label: self.label,
            node_type: self.node_type,
        }));

        let data = EntityData::Node(Box::new(NodeData::with_properties(self.properties)));

        let id = self.id.unwrap_or_else(|| self.store.next_entity_id());

        let mut entity = UnifiedEntity::new(id, kind, data);
        if let Some(xmin) = xmin {
            entity.set_xmin(xmin);
        }
        if let Some(epoch) = branch {
            entity.set_branch_origin(epoch);
        }

        for (name, vector, model) in self.embeddings {
            entity.add_embedding(super::super::EmbeddingSlot::new(name, vector, model));
        }
        for (target, target_collection, ref_type) in self.cross_links {
            entity.add_cross_ref(CrossRef::new(id, target, target_collection, ref_type));
        }
        run_preprocessors(&self.preprocessors, &mut entity)?;

        let mut edges = Vec::with_capacity(self.links.len());
        for link in self.links {
            let target = link.target;
            let edge_kind = EntityKind::GraphEdge(Box::new(GraphEdgeKind {
                label: link.label,
                from_node: id.0.to_string(),
                to_node: target.0.to_string(),
                weight: (link.weight * 1000.0) as u32,
            }));

            let edge_data = EntityData::Edge(Box::new(EdgeData::with_properties(
                link.weight,
                link.properties,
            )));
            let edge_id = self.store.next_entity_id();
            let mut edge_entity = UnifiedEntity::new(edge_id, edge_kind, edge_data);
            if let Some(xmin) = xmin {
                edge_entity.set_xmin(xmin);
            }
            if let Some(epoch) = branch {
                edge_entity.set_branch_origin(epoch);
            }

            edge_entity.add_cross_ref(CrossRef::new(
                edge_id,
                target,
                self.collection.clone(),
                RefType::RelatedTo,
            ));

            run_preprocessors(&self.preprocessors, &mut edge_entity)?;
            entity.add_cross_ref(CrossRef::new(
                id,
                edge_id,
                self.collection.clone(),
                RefType::RelatedTo,
            ));
            edges.push((edge_entity, link.metadata));
        }
        if let Some(runtime) = self.runtime.as_ref().and_then(|runtime| runtime.upgrade()) {
            let mut added: Vec<_> = edges.iter().map(|(edge, _)| edge).collect();
            added.push(&entity);
            runtime
                .validate_entity_changes(&self.collection, &added, &[])
                .map_err(|error| DevXError::Validation(error.to_string()))?;
        }
        self.store
            .insert_auto(&self.collection, entity)
            .map_err(|error| DevXError::Storage(error.to_string()))?;
        for (edge, metadata) in edges {
            let edge_id = self
                .store
                .insert_auto(&self.collection, edge)
                .map_err(|error| DevXError::Storage(error.to_string()))?;
            if !metadata.is_empty() {
                self.store
                    .set_metadata(&self.collection, edge_id, Metadata::with_fields(metadata))
                    .map_err(|error| DevXError::Storage(error.to_string()))?;
            }
        }
        if !self.metadata.is_empty() {
            self.store
                .set_metadata(&self.collection, id, Metadata::with_fields(self.metadata))
                .map_err(|error| DevXError::Storage(error.to_string()))?;
        }

        Ok(id)
    }
}

pub struct EdgeBuilder {
    runtime: Option<crate::runtime::WeakRuntime>,
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    collection: String,
    label: String,
    from_node: Option<EntityId>,
    to_node: Option<EntityId>,
    weight: f32,
    properties: HashMap<String, Value>,
    metadata: HashMap<String, MetadataValue>,
}

impl EdgeBuilder {
    pub(crate) fn with_runtime(mut self, runtime: Option<crate::runtime::WeakRuntime>) -> Self {
        self.runtime = runtime;
        self
    }

    pub(crate) fn new(
        store: Arc<UnifiedStore>,
        preprocessors: SharedPreprocessors,
        collection: impl Into<String>,
        label: impl Into<String>,
    ) -> Self {
        Self {
            runtime: None,
            store,
            preprocessors,
            collection: collection.into(),
            label: label.into(),
            from_node: None,
            to_node: None,
            weight: 1.0,
            properties: HashMap::new(),
            metadata: HashMap::new(),
        }
    }

    pub fn from(mut self, node_id: EntityId) -> Self {
        self.from_node = Some(node_id);
        self
    }

    pub fn to(mut self, node_id: EntityId) -> Self {
        self.to_node = Some(node_id);
        self
    }

    pub fn weight(mut self, weight: f32) -> Self {
        self.weight = weight;
        self
    }

    pub fn property(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn link_to_table(mut self, key: impl Into<String>, table_ref: TableRef) -> Self {
        self.metadata.insert(key.into(), table_ref.to_metadata());
        self
    }

    pub fn save(self) -> Result<EntityId, DevXError> {
        self.save_with_xmin(None)
    }

    pub(crate) fn save_with_xmin(self, xmin: Option<u64>) -> Result<EntityId, DevXError> {
        self.save_with_mvcc(xmin, None)
    }

    pub(crate) fn save_with_mvcc(
        self,
        xmin: Option<u64>,
        branch: Option<u64>,
    ) -> Result<EntityId, DevXError> {
        let runtime = self.runtime.as_ref().and_then(|runtime| runtime.upgrade());
        let store = self.store.clone();
        let _publication = runtime
            .as_ref()
            .map(|_| store.vault_publication_lock.lock());
        if let Some(runtime) = runtime.as_ref() {
            if runtime
                .vcs_is_versioned(&self.collection)
                .map_err(|error| DevXError::Storage(error.to_string()))?
                || runtime.needs_constraint_publication(&self.collection)
            {
                let branch = runtime
                    .vcs_writer_epoch(&self.collection)
                    .map_err(|error| DevXError::Storage(error.to_string()))?;
                return runtime
                    .with_versioned_graph_insert(|| {
                        let xmin = runtime
                            .write_xid(&self.collection)
                            .or_else(|| runtime.graph_insert_xid());
                        self.save_inner(xmin, branch)
                            .map_err(crate::RedDBError::from)
                    })
                    .map_err(|error| DevXError::Storage(error.to_string()));
            }
        }
        self.save_inner(xmin, branch)
    }

    fn save_inner(self, xmin: Option<u64>, branch: Option<u64>) -> Result<EntityId, DevXError> {
        let from = self
            .from_node
            .ok_or_else(|| DevXError::Validation("Edge requires 'from' node".into()))?;
        let to = self
            .to_node
            .ok_or_else(|| DevXError::Validation("Edge requires 'to' node".into()))?;

        let kind = EntityKind::GraphEdge(Box::new(GraphEdgeKind {
            label: self.label,
            from_node: from.0.to_string(),
            to_node: to.0.to_string(),
            weight: (self.weight * 1000.0) as u32,
        }));

        let mut edge_data = EdgeData::new(self.weight);
        edge_data.properties = self.properties;

        let id = self.store.next_entity_id();

        let mut entity = UnifiedEntity::new(id, kind, EntityData::Edge(Box::new(edge_data)));
        if let Some(xmin) = xmin {
            entity.set_xmin(xmin);
        }
        if let Some(epoch) = branch {
            entity.set_branch_origin(epoch);
        }

        entity.add_cross_ref(CrossRef::new(
            id,
            from,
            self.collection.clone(),
            RefType::DerivesFrom,
        ));
        entity.add_cross_ref(CrossRef::new(
            id,
            to,
            self.collection.clone(),
            RefType::RelatedTo,
        ));
        run_preprocessors(&self.preprocessors, &mut entity)?;

        if let Some(runtime) = self.runtime.as_ref().and_then(|runtime| runtime.upgrade()) {
            runtime
                .validate_entity_changes(&self.collection, &[&entity], &[])
                .map_err(|error| DevXError::Validation(error.to_string()))?;
        }
        let id = self
            .store
            .insert_auto(&self.collection, entity)
            .map_err(|e| DevXError::Storage(format!("{:?}", e)))?;

        if !self.metadata.is_empty() {
            let _ = self.store.set_metadata(
                &self.collection,
                id,
                Metadata::with_fields(self.metadata.clone()),
            );
        }

        if branch.is_none() && xmin.is_none() {
            let _ = self.store.add_cross_ref(
                &self.collection,
                from,
                &self.collection,
                id,
                RefType::RelatedTo,
                1.0,
            );
            let _ = self.store.add_cross_ref(
                &self.collection,
                to,
                &self.collection,
                id,
                RefType::RelatedTo,
                1.0,
            );
        }
        Ok(id)
    }
}

pub struct VectorBuilder {
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    collection: String,
    dense: Option<Vec<f32>>,
    sparse: Option<Vec<(u32, f32)>>,
    content: Option<String>,
    metadata: HashMap<String, MetadataValue>,
    links: Vec<(EntityId, String, RefType)>,
}

impl VectorBuilder {
    pub(crate) fn new(
        store: Arc<UnifiedStore>,
        preprocessors: SharedPreprocessors,
        collection: impl Into<String>,
    ) -> Self {
        Self {
            store,
            preprocessors,
            collection: collection.into(),
            dense: None,
            sparse: None,
            content: None,
            metadata: HashMap::new(),
            links: Vec::new(),
        }
    }

    pub fn dense(mut self, vector: Vec<f32>) -> Self {
        self.dense = Some(vector);
        self
    }

    pub fn sparse(mut self, indices_values: Vec<(u32, f32)>) -> Self {
        self.sparse = Some(indices_values);
        self
    }

    pub fn content(mut self, content: impl Into<String>) -> Self {
        self.content = Some(content.into());
        self
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn link_to_table(mut self, table_ref: TableRef) -> Self {
        self.metadata
            .insert("_source_table".to_string(), table_ref.to_metadata());
        self.links.push((
            EntityId::new(table_ref.row_id),
            table_ref.table,
            RefType::VectorToRow,
        ));
        self
    }

    pub fn link_to_node(mut self, node_ref: NodeRef) -> Self {
        self.links
            .push((node_ref.node_id, node_ref.collection, RefType::VectorToNode));
        self
    }

    pub fn save(self) -> Result<EntityId, DevXError> {
        self.save_with_xmin(None)
    }

    pub(crate) fn save_with_xmin(self, xmin: Option<u64>) -> Result<EntityId, DevXError> {
        self.save_with_mvcc(xmin, None)
    }

    pub(crate) fn save_with_mvcc(
        self,
        xmin: Option<u64>,
        branch: Option<u64>,
    ) -> Result<EntityId, DevXError> {
        let dense = self
            .dense
            .ok_or_else(|| DevXError::Validation("Vector requires dense data".into()))?;

        let dense_len = dense.len();

        let kind = EntityKind::Vector {
            collection: self.collection.clone(),
        };

        let mut vec_data = VectorData::new(dense);
        vec_data.content = self.content;

        if let Some(sparse_data) = self.sparse {
            let (indices, values): (Vec<u32>, Vec<f32>) = sparse_data.into_iter().unzip();
            let dimension = dense_len.max(
                indices
                    .iter()
                    .copied()
                    .max()
                    .map(|m| m as usize + 1)
                    .unwrap_or(0),
            );
            vec_data.sparse = Some(super::super::SparseVector::new(indices, values, dimension));
        }

        let id = self.store.next_entity_id();
        let mut entity = UnifiedEntity::new(id, kind, EntityData::Vector(Box::new(vec_data)));

        for (target, target_collection, ref_type) in self.links {
            entity.add_cross_ref(CrossRef::new(id, target, target_collection, ref_type));
        }
        run_preprocessors(&self.preprocessors, &mut entity)?;
        if let Some(xmin) = xmin {
            entity.set_xmin(xmin);
        }
        if let Some(epoch) = branch {
            entity.set_branch_origin(epoch);
        }

        let metadata = (!self.metadata.is_empty()).then(|| Metadata::with_fields(self.metadata));
        let id = self
            .store
            .insert_auto_with_metadata(&self.collection, entity, metadata)
            .map_err(|e| DevXError::Storage(format!("{:?}", e)))?;

        Ok(id)
    }
}

pub struct RowBuilder {
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    table: String,
    columns: Vec<Value>,
    named: HashMap<String, Value>,
    metadata: HashMap<String, MetadataValue>,
    links: Vec<(EntityId, String, RefType)>,
}

impl RowBuilder {
    pub(crate) fn new(
        store: Arc<UnifiedStore>,
        preprocessors: SharedPreprocessors,
        table: impl Into<String>,
        columns: Vec<(&str, Value)>,
    ) -> Self {
        let mut named = HashMap::new();
        let mut col_values = Vec::new();

        for (name, value) in columns {
            named.insert(name.to_string(), value.clone());
            col_values.push(value);
        }

        Self {
            store,
            preprocessors,
            table: table.into(),
            columns: col_values,
            named,
            metadata: HashMap::new(),
            links: Vec::new(),
        }
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn link_to_node(mut self, node_ref: NodeRef) -> Self {
        self.links
            .push((node_ref.node_id, node_ref.collection, RefType::RowToNode));
        self
    }

    pub fn link_to_vector(mut self, vector_ref: VectorRef) -> Self {
        self.links.push((
            vector_ref.vector_id,
            vector_ref.collection,
            RefType::RowToVector,
        ));
        self
    }

    pub fn save(self) -> Result<EntityId, DevXError> {
        self.save_with_mvcc(None, None)
    }

    pub(crate) fn save_with_mvcc(
        self,
        xmin: Option<u64>,
        branch: Option<u64>,
    ) -> Result<EntityId, DevXError> {
        let id = self.store.next_entity_id();

        let row_id = self
            .store
            .get_collection(&self.table)
            .map(|m| m.next_row_id())
            .unwrap_or(id.0);

        let kind = EntityKind::TableRow {
            table: Arc::from(self.table.as_str()),
            row_id,
        };

        let mut row_data = RowData::new(self.columns);
        row_data.named = Some(Box::new(self.named));

        let mut entity = UnifiedEntity::new(id, kind, EntityData::Row(row_data));
        if let Some(xmin) = xmin {
            entity.set_xmin(xmin);
        }
        if let Some(branch) = branch {
            entity.set_branch_origin(branch);
        }

        for (target, target_collection, ref_type) in self.links {
            entity.add_cross_ref(CrossRef::new(id, target, target_collection, ref_type));
        }
        run_preprocessors(&self.preprocessors, &mut entity)?;

        let id = self
            .store
            .insert_auto(&self.table, entity)
            .map_err(|e| DevXError::Storage(format!("{:?}", e)))?;

        if !self.metadata.is_empty() {
            let _ = self
                .store
                .set_metadata(&self.table, id, Metadata::with_fields(self.metadata));
        }

        Ok(id)
    }
}

pub struct KvBuilder {
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    collection: String,
    key: String,
    value: Value,
    metadata: HashMap<String, MetadataValue>,
}

impl KvBuilder {
    pub(crate) fn new(
        store: Arc<UnifiedStore>,
        preprocessors: SharedPreprocessors,
        collection: impl Into<String>,
        key: impl Into<String>,
        value: Value,
    ) -> Self {
        Self {
            store,
            preprocessors,
            collection: collection.into(),
            key: key.into(),
            value,
            metadata: HashMap::new(),
        }
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn save(self) -> Result<EntityId, DevXError> {
        let Self {
            store,
            preprocessors,
            collection,
            key,
            value,
            metadata,
        } = self;

        let columns = vec![("key", Value::text(key)), ("value", value)];
        let mut builder = RowBuilder::new(store, preprocessors, &collection, columns);
        for (k, v) in metadata {
            builder = builder.metadata(k, v);
        }
        builder.save()
    }
}

pub struct DocumentBuilder {
    store: Arc<UnifiedStore>,
    preprocessors: SharedPreprocessors,
    collection: String,
    body: HashMap<String, JsonValue>,
    metadata: HashMap<String, MetadataValue>,
    links: Vec<(EntityId, String, RefType)>,
}

impl DocumentBuilder {
    pub(crate) fn new(
        store: Arc<UnifiedStore>,
        preprocessors: SharedPreprocessors,
        collection: impl Into<String>,
    ) -> Self {
        Self {
            store,
            preprocessors,
            collection: collection.into(),
            body: HashMap::new(),
            metadata: HashMap::new(),
            links: Vec::new(),
        }
    }

    pub fn field(mut self, key: impl Into<String>, value: impl Into<JsonValue>) -> Self {
        self.body.insert(key.into(), value.into());
        self
    }

    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn link_to_node(mut self, node_ref: NodeRef) -> Self {
        self.links
            .push((node_ref.node_id, node_ref.collection, RefType::RowToNode));
        self
    }

    pub fn link_to_vector(mut self, vector_ref: VectorRef) -> Self {
        self.links.push((
            vector_ref.vector_id,
            vector_ref.collection,
            RefType::RowToVector,
        ));
        self
    }

    pub fn save(self) -> Result<EntityId, DevXError> {
        let id = self.store.next_entity_id();

        let kind = EntityKind::TableRow {
            table: Arc::from(self.collection.as_str()),
            row_id: id.0,
        };

        let body_object = JsonValue::Object(
            self.body
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let body_bytes = json_to_vec(&body_object)
            .map_err(|e| DevXError::Storage(format!("failed to serialize document body: {e}")))?;

        let mut named = HashMap::new();
        named.insert("body".to_string(), Value::Json(body_bytes));

        for (key, value) in &self.body {
            let storage_value = json_value_to_storage_value(value);
            named.insert(key.clone(), storage_value);
        }

        let mut row_data = RowData::new(Vec::new());
        row_data.named = Some(Box::new(named));

        let mut entity = UnifiedEntity::new(id, kind, EntityData::Row(row_data));

        for (target, target_collection, ref_type) in self.links {
            entity.add_cross_ref(CrossRef::new(id, target, target_collection, ref_type));
        }
        run_preprocessors(&self.preprocessors, &mut entity)?;

        let metadata = (!self.metadata.is_empty()).then(|| Metadata::with_fields(self.metadata));
        let id = self
            .store
            .insert_auto_with_metadata(&self.collection, entity, metadata)
            .map_err(|e| DevXError::Storage(format!("{:?}", e)))?;

        Ok(id)
    }
}

fn json_value_to_storage_value(value: &JsonValue) -> Value {
    match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Boolean(*b),
        JsonValue::Integer(n) => Value::Integer(*n),
        JsonValue::Number(n) => match reddb_types::types::f64_to_i64(*n) {
            Some(whole) if n.fract() == 0.0 => Value::Integer(whole),
            _ => Value::Float(*n),
        },
        JsonValue::Decimal(n) => Value::DecimalText(n.clone()),
        JsonValue::String(s) => Value::text(s.clone()),
        JsonValue::Array(_) | JsonValue::Object(_) => match json_to_vec(value) {
            Ok(bytes) => Value::Json(bytes),
            Err(_) => Value::Null,
        },
    }
}
