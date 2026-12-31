use std::collections::HashMap;
use std::sync::Arc;

use reddb_types::Value;

pub const FIRST_USER_ENTITY_ID: u64 = 1024;

pub use super::entity_id::EntityId;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EntityKind {
    TableRow { table: Arc<str>, row_id: u64 },
    GraphNode(Box<GraphNodeKind>),
    GraphEdge(Box<GraphEdgeKind>),
    Vector { collection: String },
    TimeSeriesPoint(Box<TimeSeriesPointKind>),
    QueueMessage { queue: String, position: u64 },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EntityKinds(u8);

impl EntityKinds {
    pub const TABLE: Self = Self(1);
    pub const GRAPH: Self = Self(1 << 1);
    pub const VECTOR: Self = Self(1 << 2);
    pub const TIME_SERIES: Self = Self(1 << 3);
    pub const QUEUE: Self = Self(1 << 4);
    pub(crate) const ANY: Self = Self((1 << 5) - 1);
    pub fn of(kind: &EntityKind) -> Self {
        match kind {
            EntityKind::TableRow { .. } => Self::TABLE,
            EntityKind::GraphNode(_) | EntityKind::GraphEdge(_) => Self::GRAPH,
            EntityKind::Vector { .. } => Self::VECTOR,
            EntityKind::TimeSeriesPoint(_) => Self::TIME_SERIES,
            EntityKind::QueueMessage { .. } => Self::QUEUE,
        }
    }
    pub fn insert(&mut self, other: Self) {
        self.0 |= other.0;
    }
    pub fn is_empty(self) -> bool {
        self.0 == 0
    }
    pub fn is_one(self) -> bool {
        self.0.count_ones() == 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GraphNodeKind {
    pub label: String,
    pub node_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GraphEdgeKind {
    pub label: String,
    pub from_node: String,
    pub to_node: String,
    pub weight: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimeSeriesPointKind {
    pub series: String,
    pub metric: String,
}

impl EntityKind {
    pub fn storage_type(&self) -> &'static str {
        match self {
            Self::TableRow { .. } => "table",
            Self::GraphNode(_) => "graph_node",
            Self::GraphEdge(_) => "graph_edge",
            Self::Vector { .. } => "vector",
            Self::TimeSeriesPoint(_) => "timeseries",
            Self::QueueMessage { .. } => "queue",
        }
    }
    pub fn collection(&self) -> &str {
        match self {
            Self::TableRow { table, .. } => table,
            Self::GraphNode(n) => &n.label,
            Self::GraphEdge(e) => &e.label,
            Self::Vector { collection } => collection,
            Self::TimeSeriesPoint(ts) => &ts.series,
            Self::QueueMessage { queue, .. } => queue,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum EntityData {
    Row(RowData),
    Node(Box<NodeData>),
    Edge(Box<EdgeData>),
    Vector(Box<VectorData>),
    TimeSeries(Box<TimeSeriesData>),
    QueueMessage(Box<QueueMessageData>),
}

impl EntityData {
    pub fn is_row(&self) -> bool {
        matches!(self, Self::Row(_))
    }
    pub fn is_node(&self) -> bool {
        matches!(self, Self::Node(_))
    }
    pub fn is_edge(&self) -> bool {
        matches!(self, Self::Edge(_))
    }
    pub fn is_vector(&self) -> bool {
        matches!(self, Self::Vector(_))
    }
    pub fn as_row(&self) -> Option<&RowData> {
        match self {
            Self::Row(r) => Some(r),
            _ => None,
        }
    }
    pub fn as_node(&self) -> Option<&NodeData> {
        match self {
            Self::Node(n) => Some(n.as_ref()),
            _ => None,
        }
    }
    pub fn as_edge(&self) -> Option<&EdgeData> {
        match self {
            Self::Edge(e) => Some(e.as_ref()),
            _ => None,
        }
    }
    pub fn as_vector(&self) -> Option<&VectorData> {
        match self {
            Self::Vector(v) => Some(v.as_ref()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct RowData {
    pub columns: Vec<Value>,
    pub named: Option<Box<HashMap<String, Value>>>,
    pub schema: Option<std::sync::Arc<Vec<String>>>,
}

impl RowData {
    pub fn new(columns: Vec<Value>) -> Self {
        Self {
            columns,
            ..Default::default()
        }
    }
    pub fn with_names(columns: Vec<Value>, names: Vec<String>) -> Self {
        let named: HashMap<String, Value> =
            names.into_iter().zip(columns.iter().cloned()).collect();
        Self {
            columns,
            named: Some(Box::new(named)),
            schema: None,
        }
    }
    #[cfg(feature = "full")]
    pub(crate) fn compact_with_schema(&mut self, schema: &std::sync::Arc<Vec<String>>) -> bool {
        if let Some(named) = &self.named {
            if named.len() != schema.len() || schema.iter().any(|name| !named.contains_key(name)) {
                return false;
            }
            if !self.columns.is_empty()
                && (self.columns.len() != schema.len()
                    || schema
                        .iter()
                        .zip(&self.columns)
                        .any(|(name, value)| named.get(name) != Some(value)))
            {
                return false;
            }
            let mut named = self.named.take().expect("validated named row");
            self.columns = schema
                .iter()
                .map(|name| named.remove(name).expect("validated schema field"))
                .collect();
            self.schema = Some(std::sync::Arc::clone(schema));
            return true;
        }
        let Some(existing) = &self.schema else {
            return false;
        };
        if self.columns.len() != schema.len() || existing.len() != schema.len() {
            return false;
        }
        if std::sync::Arc::ptr_eq(existing, schema) {
            return false;
        }
        if existing.as_slice() == schema.as_slice() {
            self.schema = Some(std::sync::Arc::clone(schema));
            return false;
        }
        let Some(perm) = Self::schema_permutation(existing, schema) else {
            return false;
        };
        self.realign_columns_with_permutation(schema, &perm);
        true
    }
    #[cfg(feature = "full")]
    pub(crate) fn schema_permutation(existing: &[String], target: &[String]) -> Option<Vec<usize>> {
        if existing.len() != target.len() {
            return None;
        }
        let mut used = vec![false; existing.len()];
        let mut perm = Vec::with_capacity(target.len());
        for name in target {
            let src = existing.iter().position(|candidate| candidate == name)?;
            if used[src] {
                return None;
            }
            used[src] = true;
            perm.push(src);
        }
        Some(perm)
    }
    #[cfg(feature = "full")]
    pub(crate) fn realign_columns_with_permutation(
        &mut self,
        schema: &std::sync::Arc<Vec<String>>,
        perm: &[usize],
    ) {
        debug_assert_eq!(self.columns.len(), perm.len());
        debug_assert_eq!(schema.len(), perm.len());
        let mut old = std::mem::take(&mut self.columns);
        let mut reordered = Vec::with_capacity(perm.len());
        for &src in perm {
            reordered.push(std::mem::replace(&mut old[src], Value::Null));
        }
        self.columns = reordered;
        self.schema = Some(std::sync::Arc::clone(schema));
    }
    #[cfg(feature = "full")]
    pub(crate) fn is_positional(&self) -> bool {
        self.named.is_none() && self.schema.is_none() && !self.columns.is_empty()
    }
    pub fn has_kv_shape(&self) -> bool {
        let width = if let Some(named) = &self.named {
            named.len()
        } else if let Some(schema) = &self.schema {
            if schema.len() != self.columns.len() {
                return false;
            }
            schema.len()
        } else {
            return false;
        };
        match width {
            2 => self.get_field("key").is_some() && self.get_field("value").is_some(),
            1 => self.get_field("key").is_some() || self.get_field("value").is_some(),
            _ => false,
        }
    }
    pub fn get_field(&self, name: &str) -> Option<&Value> {
        if let Some(ref named) = self.named {
            return named.get(name);
        }
        if let Some(ref schema) = self.schema {
            if let Some(idx) = schema.iter().position(|s| s == name) {
                return self.columns.get(idx);
            }
        }
        None
    }
    #[inline]
    pub fn get_field_at(&self, index: Option<usize>, name: &str) -> Option<&Value> {
        if self.named.is_none() {
            let value = index
                .filter(|&index| {
                    self.schema
                        .as_ref()
                        .is_none_or(|names| names.get(index).is_some_and(|own| own == name))
                })
                .and_then(|index| self.columns.get(index));
            if value.is_some() {
                return value;
            }
        }
        self.get_field(name)
    }
    pub fn iter_fields(&self) -> Box<dyn Iterator<Item = (&str, &Value)> + '_> {
        if let Some(ref named) = self.named {
            Box::new(named.iter().map(|(k, v)| (k.as_str(), v)))
        } else if let Some(ref schema) = self.schema {
            Box::new(
                schema
                    .iter()
                    .zip(self.columns.iter())
                    .map(|(k, v)| (k.as_str(), v)),
            )
        } else {
            Box::new(std::iter::empty())
        }
    }
    pub fn get(&self, index: usize) -> Option<&Value> {
        self.columns.get(index)
    }
    pub fn get_by_name(&self, name: &str) -> Option<&Value> {
        self.named.as_ref()?.get(name)
    }
    pub fn len(&self) -> usize {
        self.columns.len()
    }
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodeData {
    pub properties: HashMap<String, Value>,
}

impl NodeData {
    pub fn new() -> Self {
        Self {
            properties: HashMap::new(),
        }
    }
    pub fn with_properties(properties: HashMap<String, Value>) -> Self {
        Self { properties }
    }
    pub fn set(&mut self, key: impl Into<String>, value: Value) {
        self.properties.insert(key.into(), value);
    }
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.properties.get(key)
    }
    pub fn has(&self, key: &str) -> bool {
        self.properties.contains_key(key)
    }
}

impl Default for NodeData {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgeData {
    pub properties: HashMap<String, Value>,
    pub weight: f32,
}

impl EdgeData {
    pub fn new(weight: f32) -> Self {
        Self {
            properties: HashMap::new(),
            weight,
        }
    }
    pub fn with_properties(weight: f32, properties: HashMap<String, Value>) -> Self {
        Self { properties, weight }
    }
    pub fn set(&mut self, key: impl Into<String>, value: Value) {
        self.properties.insert(key.into(), value);
    }
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.properties.get(key)
    }
}

impl Default for EdgeData {
    fn default() -> Self {
        Self::new(1.0)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorData {
    pub dense: Vec<f32>,
    pub sparse: Option<SparseVector>,
    pub content: Option<String>,
}

impl VectorData {
    pub fn new(dense: Vec<f32>) -> Self {
        Self {
            dense,
            sparse: None,
            content: None,
        }
    }
    pub fn with_sparse(dense: Vec<f32>, sparse: SparseVector) -> Self {
        Self {
            dense,
            sparse: Some(sparse),
            content: None,
        }
    }
    pub fn with_content(mut self, content: impl Into<String>) -> Self {
        self.content = Some(content.into());
        self
    }
    pub fn dimension(&self) -> usize {
        self.dense.len()
    }
    pub fn is_hybrid(&self) -> bool {
        self.sparse.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct TimeSeriesData {
    pub metric: String,
    pub series_id: Option<u64>,
    pub timestamp_ns: u64,
    pub value: f64,
    pub tags: std::collections::HashMap<String, String>,
    pub fields: std::collections::HashMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueMessageData {
    pub payload: Value,
    pub priority: Option<i32>,
    pub enqueued_at_ns: u64,
    pub attempts: u32,
    pub max_attempts: u32,
    pub acked: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SparseVector {
    pub indices: Vec<u32>,
    pub values: Vec<f32>,
    pub dimension: usize,
}

impl SparseVector {
    pub fn new(indices: Vec<u32>, values: Vec<f32>, dimension: usize) -> Self {
        debug_assert_eq!(indices.len(), values.len());
        Self {
            indices,
            values,
            dimension,
        }
    }
    pub fn nnz(&self) -> usize {
        self.indices.len()
    }
    pub fn sparsity(&self) -> f32 {
        if self.dimension == 0 {
            1.0
        } else {
            1.0 - (self.nnz() as f32 / self.dimension as f32)
        }
    }
    pub fn get(&self, index: u32) -> f32 {
        self.indices
            .iter()
            .position(|&i| i == index)
            .map(|pos| self.values[pos])
            .unwrap_or(0.0)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EmbeddingSlot {
    pub name: String,
    pub vector: Vec<f32>,
    pub model: String,
    pub dimension: usize,
    pub generated_at: u64,
}

use crate::clock::current_unix_secs;

impl EmbeddingSlot {
    pub fn new(name: impl Into<String>, vector: Vec<f32>, model: impl Into<String>) -> Self {
        let dimension = vector.len();
        Self {
            name: name.into(),
            vector,
            model: model.into(),
            dimension,
            generated_at: current_unix_secs(),
        }
    }
}

#[repr(C)]
#[derive(Debug, Clone, PartialEq)]
pub struct UnifiedEntity {
    pub id: EntityId,
    pub xmin: u64,
    pub xmax: u64,
    pub field_bloom: u64,
    logical_id_raw: u64,
    pub data: EntityData,
    pub kind: EntityKind,
    pub sequence_id: u64,
    pub created_at: u64,
    pub updated_at: u64,
    aux: Option<Box<EntityAux>>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct EntityAux {
    pub embeddings: Vec<EmbeddingSlot>,
    pub cross_refs: Vec<CrossRef>,
    pub branch: Option<BranchVersion>,
    pub explicit_zero_logical_id: bool,
    pub commit_hlc: Option<crate::hlc::HlcTimestamp>,
    pub delete_hlc: Option<crate::hlc::HlcTimestamp>,
}

impl EntityAux {
    pub fn is_empty(&self) -> bool {
        self.embeddings.is_empty()
            && self.cross_refs.is_empty()
            && self.branch.is_none()
            && !self.explicit_zero_logical_id
            && self.commit_hlc.is_none()
            && self.delete_hlc.is_none()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BranchVersion {
    pub origin: u64,
    pub deletions: Vec<(u64, u64)>,
}

impl UnifiedEntity {
    pub fn canonicalize_system_collection_names(&mut self) {
        match &mut self.kind {
            EntityKind::TableRow { table, .. } => {
                if let Some(canonical) = super::system_collection_names::canonical_name(table) {
                    *table = Arc::from(canonical);
                }
            }
            EntityKind::Vector { collection } => {
                if let Some(canonical) = super::system_collection_names::canonical_name(collection)
                {
                    *collection = canonical.to_owned();
                }
            }
            EntityKind::TimeSeriesPoint(point) => {
                if let Some(canonical) =
                    super::system_collection_names::canonical_name(&point.series)
                {
                    point.series = canonical.to_owned();
                }
            }
            EntityKind::QueueMessage { queue, .. } => {
                if let Some(canonical) = super::system_collection_names::canonical_name(queue) {
                    *queue = canonical.to_owned();
                }
            }
            EntityKind::GraphNode(_) | EntityKind::GraphEdge(_) => {}
        }
        if let Some(aux) = &mut self.aux {
            for reference in &mut aux.cross_refs {
                if let Some(canonical) =
                    super::system_collection_names::canonical_name(&reference.target_collection)
                {
                    reference.target_collection = canonical.to_owned();
                }
            }
        }
    }
    pub fn embeddings(&self) -> &[EmbeddingSlot] {
        self.aux
            .as_ref()
            .map(|a| a.embeddings.as_slice())
            .unwrap_or(&[])
    }
    pub fn cross_refs(&self) -> &[CrossRef] {
        self.aux
            .as_ref()
            .map(|a| a.cross_refs.as_slice())
            .unwrap_or(&[])
    }
    pub fn embeddings_mut(&mut self) -> &mut Vec<EmbeddingSlot> {
        &mut self.aux.get_or_insert_with(Default::default).embeddings
    }
    pub fn cross_refs_mut(&mut self) -> &mut Vec<CrossRef> {
        &mut self.aux.get_or_insert_with(Default::default).cross_refs
    }
    pub fn has_aux(&self) -> bool {
        self.aux.is_some()
    }
}

#[inline]
pub fn field_name_bloom(name: &str) -> u64 {
    let b = name.as_bytes();
    if b.is_empty() {
        return 0;
    }
    1u64 << (b[b.len() / 2] & 63)
}

pub fn compute_entity_field_bloom(data: &EntityData) -> u64 {
    match data {
        EntityData::Row(row) => {
            if row.schema.is_some() {
                return 0;
            }
            if let Some(named) = &row.named {
                let mut bloom = named.keys().fold(0u64, |acc, k| acc | field_name_bloom(k));
                if let Some(Value::Json(bytes)) = named.get("body") {
                    if let Ok(names) = reddb_types::document_body_codec::field_names(bytes) {
                        for name in names {
                            bloom |= field_name_bloom(&name);
                        }
                    }
                }
                bloom
            } else {
                0
            }
        }
        EntityData::Node(node) => node
            .properties
            .keys()
            .fold(0u64, |acc, k| acc | field_name_bloom(k)),
        EntityData::Edge(edge) => edge
            .properties
            .keys()
            .fold(0u64, |acc, k| acc | field_name_bloom(k)),
        _ => 0,
    }
}

impl UnifiedEntity {
    pub fn new(id: EntityId, kind: EntityKind, data: EntityData) -> Self {
        let now = current_unix_secs();
        let field_bloom = compute_entity_field_bloom(&data);
        Self::new_at_with_bloom(id, kind, data, now, field_bloom)
    }
    #[inline]
    pub fn new_at_with_bloom(
        id: EntityId,
        kind: EntityKind,
        data: EntityData,
        now: u64,
        field_bloom: u64,
    ) -> Self {
        Self {
            id,
            logical_id_raw: 0,
            kind,
            created_at: now,
            updated_at: now,
            data,
            sequence_id: 0,
            field_bloom,
            xmin: 0,
            xmax: 0,
            aux: None,
        }
    }
    #[inline]
    pub fn from_decoded(
        id: EntityId,
        kind: EntityKind,
        data: EntityData,
        created_at: u64,
        updated_at: u64,
        sequence_id: u64,
    ) -> Self {
        let field_bloom = compute_entity_field_bloom(&data);
        Self::from_decoded_with_bloom(
            id,
            kind,
            data,
            created_at,
            updated_at,
            sequence_id,
            field_bloom,
        )
    }
    #[inline]
    pub fn from_decoded_with_bloom(
        id: EntityId,
        kind: EntityKind,
        data: EntityData,
        created_at: u64,
        updated_at: u64,
        sequence_id: u64,
        field_bloom: u64,
    ) -> Self {
        Self {
            id,
            logical_id_raw: 0,
            kind,
            created_at,
            updated_at,
            data,
            sequence_id,
            field_bloom,
            xmin: 0,
            xmax: 0,
            aux: None,
        }
    }
    #[inline]
    pub fn schema_field_bloom(schema: &[String]) -> u64 {
        schema
            .iter()
            .fold(0u64, |acc, k| acc | field_name_bloom(k.as_str()))
    }
    #[inline]
    pub fn now_unix_secs() -> u64 {
        current_unix_secs()
    }
    #[inline]
    pub fn is_visible(&self, snapshot_xid: u64) -> bool {
        if self.xmin != 0 && self.xmin > snapshot_xid {
            return false;
        }
        if self.xmax != 0 && self.xmax <= snapshot_xid {
            return false;
        }
        true
    }
    #[inline]
    pub fn set_xmin(&mut self, xid: u64) {
        self.xmin = xid;
    }
    #[inline]
    pub fn set_xmax(&mut self, xid: u64) {
        self.xmax = xid;
        if xid == 0 {
            self.clear_delete_hlc();
        }
    }
    pub fn branch_version(&self) -> Option<&BranchVersion> {
        self.aux.as_deref()?.branch.as_ref()
    }
    pub fn set_branch_origin(&mut self, epoch: u64) {
        self.aux.get_or_insert_with(Default::default).branch = Some(BranchVersion {
            origin: epoch,
            deletions: Vec::new(),
        });
    }
    pub fn clear_branch_version(&mut self) {
        if let Some(aux) = self.aux.as_deref_mut() {
            aux.branch = None;
        }
    }
    #[inline]
    pub fn commit_hlc(&self) -> Option<crate::hlc::HlcTimestamp> {
        self.aux.as_deref()?.commit_hlc
    }
    #[inline]
    pub fn set_commit_hlc(&mut self, ts: crate::hlc::HlcTimestamp) {
        self.aux.get_or_insert_with(Default::default).commit_hlc = Some(ts);
    }
    #[inline]
    pub fn clear_commit_hlc(&mut self) {
        if let Some(aux) = self.aux.as_deref_mut() {
            aux.commit_hlc = None;
            if aux.is_empty() {
                self.aux = None;
            }
        }
    }
    #[inline]
    pub fn delete_hlc(&self) -> Option<crate::hlc::HlcTimestamp> {
        self.aux.as_deref()?.delete_hlc
    }
    #[inline]
    pub fn set_delete_hlc(&mut self, ts: crate::hlc::HlcTimestamp) {
        self.aux.get_or_insert_with(Default::default).delete_hlc = Some(ts);
    }
    #[inline]
    pub fn clear_delete_hlc(&mut self) {
        if let Some(aux) = self.aux.as_deref_mut() {
            aux.delete_hlc = None;
            if aux.is_empty() {
                self.aux = None;
            }
        }
    }
    pub fn branch_xmax(&self, epoch: u64) -> u64 {
        match self.branch_version() {
            Some(branch) if branch.origin != epoch => branch
                .deletions
                .binary_search_by_key(&epoch, |(owner, _)| *owner)
                .map_or(0, |index| branch.deletions[index].1),
            _ => self.xmax,
        }
    }
    pub fn set_branch_xmax(&mut self, epoch: u64, xid: u64) {
        let Some(branch) = self.aux.as_deref_mut().and_then(|aux| aux.branch.as_mut()) else {
            self.xmax = xid;
            return;
        };
        if branch.origin == epoch {
            self.xmax = xid;
            return;
        }
        match branch
            .deletions
            .binary_search_by_key(&epoch, |(owner, _)| *owner)
        {
            Ok(index) if xid == 0 => {
                branch.deletions.remove(index);
            }
            Ok(index) => branch.deletions[index].1 = xid,
            Err(index) if xid != 0 => branch.deletions.insert(index, (epoch, xid)),
            Err(_) => {}
        }
    }
    pub fn retain_branch_deletions(&mut self, mut keep: impl FnMut(u64) -> bool) {
        if let Some(branch) = self.aux.as_deref_mut().and_then(|aux| aux.branch.as_mut()) {
            branch.deletions.retain(|(_, xid)| keep(*xid));
        }
    }
    pub fn max_transaction_id(&self) -> u64 {
        self.branch_version()
            .map_or(self.xmin.max(self.xmax), |branch| {
                branch
                    .deletions
                    .iter()
                    .fold(self.xmin.max(self.xmax), |high, (_, xid)| high.max(*xid))
            })
    }
    #[inline]
    pub fn logical_id(&self) -> EntityId {
        if self.logical_id_raw != 0 {
            EntityId::new(self.logical_id_raw)
        } else if self
            .aux
            .as_deref()
            .is_some_and(|aux| aux.explicit_zero_logical_id)
        {
            EntityId::new(0)
        } else {
            self.id
        }
    }
    #[inline]
    pub fn has_explicit_logical_id(&self) -> bool {
        self.logical_id_raw != 0
            || self
                .aux
                .as_deref()
                .is_some_and(|aux| aux.explicit_zero_logical_id)
    }
    #[inline]
    pub fn set_logical_id(&mut self, logical_id: EntityId) {
        let raw = logical_id.raw();
        self.logical_id_raw = raw;
        if raw == 0 {
            self.aux
                .get_or_insert_with(Default::default)
                .explicit_zero_logical_id = true;
        } else if let Some(aux) = self.aux.as_deref_mut() {
            aux.explicit_zero_logical_id = false;
        }
    }
    #[inline]
    pub fn ensure_table_logical_id(&mut self) {
        if !self.has_explicit_logical_id()
            && matches!(
                self.kind,
                EntityKind::TableRow { .. } | EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
            )
        {
            self.set_logical_id(self.id);
        }
    }
    pub fn table_row(
        id: EntityId,
        table: impl Into<Arc<str>>,
        row_id: u64,
        columns: Vec<Value>,
    ) -> Self {
        Self::new(
            id,
            EntityKind::TableRow {
                table: table.into(),
                row_id,
            },
            EntityData::Row(RowData::new(columns)),
        )
    }
    pub fn graph_node(
        id: EntityId,
        label: impl Into<String>,
        node_type: impl Into<String>,
        properties: HashMap<String, Value>,
    ) -> Self {
        Self::new(
            id,
            EntityKind::GraphNode(Box::new(GraphNodeKind {
                label: label.into(),
                node_type: node_type.into(),
            })),
            EntityData::Node(Box::new(NodeData::with_properties(properties))),
        )
    }
    pub fn graph_edge(
        id: EntityId,
        label: impl Into<String>,
        from: impl Into<String>,
        to: impl Into<String>,
        weight: f32,
        properties: HashMap<String, Value>,
    ) -> Self {
        Self::new(
            id,
            EntityKind::GraphEdge(Box::new(GraphEdgeKind {
                label: label.into(),
                from_node: from.into(),
                to_node: to.into(),
                weight: (weight * 1000.0) as u32,
            })),
            EntityData::Edge(Box::new(EdgeData::with_properties(weight, properties))),
        )
    }
    pub fn vector(id: EntityId, collection: impl Into<String>, vector: Vec<f32>) -> Self {
        Self::new(
            id,
            EntityKind::Vector {
                collection: collection.into(),
            },
            EntityData::Vector(Box::new(VectorData::new(vector))),
        )
    }
    pub fn add_embedding(&mut self, slot: EmbeddingSlot) {
        self.embeddings_mut().push(slot);
        self.touch();
    }
    pub fn add_cross_ref(&mut self, cross_ref: CrossRef) {
        self.cross_refs_mut().push(cross_ref);
        self.touch();
    }
    pub fn get_embedding(&self, name: &str) -> Option<&EmbeddingSlot> {
        self.embeddings().iter().find(|e| e.name == name)
    }
    fn touch(&mut self) {
        self.updated_at = current_unix_secs();
    }
    pub fn is_stale(&self, max_age_secs: u64) -> bool {
        let now = current_unix_secs();
        now.saturating_sub(self.updated_at) > max_age_secs
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CrossRef {
    pub source: EntityId,
    pub target: EntityId,
    pub target_collection: String,
    pub ref_type: RefType,
    pub weight: f32,
    pub created_at: u64,
}

impl CrossRef {
    pub fn new(
        source: EntityId,
        target: EntityId,
        target_collection: impl Into<String>,
        ref_type: RefType,
    ) -> Self {
        Self {
            source,
            target,
            target_collection: target_collection.into(),
            ref_type,
            weight: 1.0,
            created_at: current_unix_secs(),
        }
    }
    pub fn with_weight(
        source: EntityId,
        target: EntityId,
        target_collection: impl Into<String>,
        ref_type: RefType,
        weight: f32,
    ) -> Self {
        let mut cr = Self::new(source, target, target_collection, ref_type);
        cr.weight = weight;
        cr
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefType {
    RowToNode,
    RowToEdge,
    NodeToRow,
    RowToVector,
    VectorToRow,
    NodeToVector,
    EdgeToVector,
    VectorToNode,
    SimilarTo,
    RelatedTo,
    DerivesFrom,
    Mentions,
    Contains,
    DependsOn,
}

impl RefType {
    pub fn inverse(&self) -> Option<Self> {
        match self {
            Self::RowToNode => Some(Self::NodeToRow),
            Self::NodeToRow => Some(Self::RowToNode),
            Self::RowToVector => Some(Self::VectorToRow),
            Self::VectorToRow => Some(Self::RowToVector),
            Self::NodeToVector => Some(Self::VectorToNode),
            Self::VectorToNode => Some(Self::NodeToVector),
            Self::SimilarTo => Some(Self::SimilarTo),
            Self::RelatedTo => Some(Self::RelatedTo),
            _ => None,
        }
    }
    pub fn is_symmetric(&self) -> bool {
        matches!(self, Self::SimilarTo | Self::RelatedTo)
    }
    pub fn to_byte(&self) -> u8 {
        match self {
            Self::RowToNode => 0,
            Self::RowToEdge => 1,
            Self::NodeToRow => 2,
            Self::RowToVector => 3,
            Self::VectorToRow => 4,
            Self::NodeToVector => 5,
            Self::EdgeToVector => 6,
            Self::VectorToNode => 7,
            Self::SimilarTo => 8,
            Self::RelatedTo => 9,
            Self::DerivesFrom => 10,
            Self::Mentions => 11,
            Self::Contains => 12,
            Self::DependsOn => 13,
        }
    }
    pub fn from_byte(byte: u8) -> Self {
        match byte {
            0 => Self::RowToNode,
            1 => Self::RowToEdge,
            2 => Self::NodeToRow,
            3 => Self::RowToVector,
            4 => Self::VectorToRow,
            5 => Self::NodeToVector,
            6 => Self::EdgeToVector,
            7 => Self::VectorToNode,
            8 => Self::SimilarTo,
            9 => Self::RelatedTo,
            10 => Self::DerivesFrom,
            11 => Self::Mentions,
            12 => Self::Contains,
            13 => Self::DependsOn,
            _ => Self::RelatedTo,
        }
    }
}

impl From<Vec<Value>> for RowData {
    fn from(columns: Vec<Value>) -> Self {
        RowData::new(columns)
    }
}

impl From<HashMap<String, Value>> for NodeData {
    fn from(properties: HashMap<String, Value>) -> Self {
        NodeData::with_properties(properties)
    }
}

impl From<Vec<f32>> for VectorData {
    fn from(dense: Vec<f32>) -> Self {
        VectorData::new(dense)
    }
}

impl From<(Vec<f32>, SparseVector)> for VectorData {
    fn from((dense, sparse): (Vec<f32>, SparseVector)) -> Self {
        VectorData::with_sparse(dense, sparse)
    }
}

impl UnifiedEntity {
    pub fn from_properties(
        id: EntityId,
        label: impl Into<String>,
        node_type: impl Into<String>,
        properties: impl IntoIterator<Item = (impl Into<String>, Value)>,
    ) -> Self {
        let props: HashMap<String, Value> =
            properties.into_iter().map(|(k, v)| (k.into(), v)).collect();
        Self::graph_node(id, label, node_type, props)
    }
    pub fn into_row(self) -> Option<RowData> {
        match self.data {
            EntityData::Row(r) => Some(r),
            _ => None,
        }
    }
    pub fn into_node(self) -> Option<NodeData> {
        match self.data {
            EntityData::Node(n) => Some(*n),
            _ => None,
        }
    }
    pub fn into_edge(self) -> Option<EdgeData> {
        match self.data {
            EntityData::Edge(e) => Some(*e),
            _ => None,
        }
    }
    pub fn into_vector(self) -> Option<VectorData> {
        match self.data {
            EntityData::Vector(v) => Some(*v),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn kv_shape_is_independent_of_column_storage() {
        for (fields, expected) in [
            (vec!["key", "value"], true),
            (vec!["value", "key"], true),
            (vec!["key"], true),
            (vec!["value"], true),
            (vec!["key", "value", "version"], false),
            (vec!["other", "value"], false),
            (vec!["other"], false),
            (vec![], false),
        ] {
            let names = fields
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>();
            let mut row = RowData::with_names(vec![Value::Null; names.len()], names.clone());
            assert_eq!(row.has_kv_shape(), expected);
            row.named = None;
            row.schema = Some(std::sync::Arc::new(names));
            assert_eq!(row.has_kv_shape(), expected);
            row.columns.clear();
            assert!(!row.has_kv_shape());
        }
    }
    #[test]
    fn test_entity_creation() {
        let id = EntityId::new(1);
        let entity = UnifiedEntity::table_row(
            id,
            "users",
            100,
            vec![Value::text("alice".to_string()), Value::Integer(25)],
        );
        assert!(entity.data.is_row());
        assert_eq!(entity.kind.storage_type(), "table");
        assert_eq!(entity.kind.collection(), "users");
    }
    #[test]
    fn test_cross_refs() {
        let id1 = EntityId::new(1);
        let id2 = EntityId::new(2);
        let cross_ref = CrossRef::new(id1, id2, "nodes", RefType::RowToNode);
        assert_eq!(cross_ref.source, id1);
        assert_eq!(cross_ref.target, id2);
        assert_eq!(cross_ref.ref_type.inverse(), Some(RefType::NodeToRow));
    }
    #[test]
    fn test_sparse_vector() {
        let sparse = SparseVector::new(vec![0, 5, 10], vec![1.0, 2.0, 3.0], 100);
        assert_eq!(sparse.nnz(), 3);
        assert_eq!(sparse.get(5), 2.0);
        assert_eq!(sparse.get(3), 0.0);
        assert!(sparse.sparsity() > 0.9);
    }
    #[test]
    fn test_embedding_slots() {
        let mut entity = UnifiedEntity::table_row(
            EntityId::new(1),
            "documents",
            1,
            vec![Value::text("Hello world".to_string())],
        );
        entity.add_embedding(EmbeddingSlot::new(
            "content",
            vec![0.1, 0.2, 0.3],
            "text-embedding-3-small",
        ));
        assert_eq!(entity.embeddings().len(), 1);
        assert!(entity.get_embedding("content").is_some());
        assert!(entity.get_embedding("summary").is_none());
    }
    #[test]
    fn unified_entity_packs_hot_scan_header_inside_first_cache_line() {
        assert_eq!(std::mem::offset_of!(UnifiedEntity, id), 0);
        assert_eq!(std::mem::offset_of!(UnifiedEntity, xmin), 8);
        assert_eq!(std::mem::offset_of!(UnifiedEntity, xmax), 16);
        assert_eq!(std::mem::offset_of!(UnifiedEntity, field_bloom), 24);
        assert_eq!(std::mem::offset_of!(UnifiedEntity, logical_id_raw), 32);
        assert!(std::mem::offset_of!(UnifiedEntity, logical_id_raw) + 8 <= 64);
    }
    #[test]
    fn from_decoded_matches_new_semantics_without_clock_overwrite() {
        let schema = Arc::new(vec!["id".to_string(), "thread_id".to_string()]);
        let columnar_data = EntityData::Row(RowData {
            columns: vec![Value::Integer(7), Value::text("t-1")],
            named: None,
            schema: Some(Arc::clone(&schema)),
        });
        let kind = EntityKind::TableRow {
            table: Arc::from("messages"),
            row_id: 7,
        };
        let decoded_columnar = UnifiedEntity::from_decoded(
            EntityId::new(11),
            kind.clone(),
            columnar_data.clone(),
            100,
            200,
            9,
        );
        let mut via_new = UnifiedEntity::new(EntityId::new(11), kind.clone(), columnar_data);
        via_new.created_at = 100;
        via_new.updated_at = 200;
        via_new.sequence_id = 9;
        assert_eq!(decoded_columnar, via_new);
        assert_eq!(decoded_columnar.field_bloom, 0);
        let named_data = EntityData::Row(RowData::with_names(
            vec![Value::Integer(7), Value::text("t-1")],
            vec!["id".to_string(), "thread_id".to_string()],
        ));
        let decoded_named = UnifiedEntity::from_decoded(
            EntityId::new(12),
            kind.clone(),
            named_data.clone(),
            300,
            400,
            10,
        );
        let mut via_new_named = UnifiedEntity::new(EntityId::new(12), kind, named_data);
        via_new_named.created_at = 300;
        via_new_named.updated_at = 400;
        via_new_named.sequence_id = 10;
        assert_eq!(decoded_named, via_new_named);
        assert_ne!(decoded_named.field_bloom, 0);
    }
    #[test]
    fn entity_aux_commit_hlc_preserves_empty_invariant_and_layout() {
        let ts = crate::hlc::HlcTimestamp::new(1_700_000_000_000, 7);
        let mut aux = EntityAux::default();
        assert!(aux.is_empty());
        aux.commit_hlc = Some(ts);
        assert!(!aux.is_empty());
        aux.commit_hlc = None;
        assert!(aux.is_empty());

        let mut entity = UnifiedEntity::table_row(EntityId::new(9), "orders", 1, vec![]);
        assert_eq!(entity.commit_hlc(), None);
        assert!(!entity.has_aux());
        entity.set_commit_hlc(ts);
        assert_eq!(entity.commit_hlc(), Some(ts));
        assert!(entity.has_aux());
        entity.clear_commit_hlc();
        assert_eq!(entity.commit_hlc(), None);
        assert!(!entity.has_aux());

        let del_ts = crate::hlc::HlcTimestamp::new(1_700_000_000_200, 1);
        assert_eq!(entity.delete_hlc(), None);
        entity.set_delete_hlc(del_ts);
        assert_eq!(entity.delete_hlc(), Some(del_ts));
        assert!(entity.has_aux());
        entity.clear_delete_hlc();
        assert_eq!(entity.delete_hlc(), None);
        assert!(!entity.has_aux());

        entity.set_xmax(42);
        entity.set_delete_hlc(del_ts);
        assert_eq!(entity.delete_hlc(), Some(del_ts));
        entity.set_xmax(0);
        assert_eq!(entity.xmax, 0);
        assert_eq!(entity.delete_hlc(), None);
        assert!(!entity.has_aux());
    }
}
