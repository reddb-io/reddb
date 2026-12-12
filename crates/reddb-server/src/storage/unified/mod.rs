//! Unified Storage Layer
//!
//! This module provides a unified abstraction over Tables, Graphs, and Vectors,
//! enabling queries that seamlessly combine all storage types.
//!
//! # Architecture
//!
//! ```text
//! ┌──────────────────────────────────────────────────────────────────────────┐
//! │                        UnifiedStore (Core API)                           │
//! ├──────────────────────────────────────────────────────────────────────────┤
//! │                        SegmentManager (Lifecycle)                        │
//! │   ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────────────┐  │
//! │   │ GrowingSegment  │  │ SealedSegment   │  │ Background Tasks        │  │
//! │   │ (In-memory)     │→→│ (Indexed)       │→→│ (Seal, Compact, Archive)│  │
//! │   └─────────────────┘  └─────────────────┘  └─────────────────────────┘  │
//! ├──────────────────────────────────────────────────────────────────────────┤
//! │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌─────────────┐   │
//! │  │ UnifiedEntity│  │ EntityData   │  │ Metadata     │  │ CrossRefs   │   │
//! │  │ (Core type)  │  │ (Variants)   │  │ (Type-aware) │  │ (Links)     │   │
//! │  └──────────────┘  └──────────────┘  └──────────────┘  └─────────────┘   │
//! └──────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Entity Kinds
//!
//! - **TableRow**: A row in a structured table with schema
//! - **GraphNode**: A vertex in the graph with label and properties
//! - **GraphEdge**: A directed edge between nodes with weight
//! - **Vector**: A dense/sparse vector in a collection
//!
//! # Cross-References
//!
//! Entities can reference each other across storage types:
//! - TableRow → GraphNode (row represents a node)
//! - GraphNode → Vector (node has embeddings)
//! - Vector → TableRow (embedding source)

pub mod bitmap_index;
pub mod column_block;
pub mod context_index;
pub mod devx;
pub mod dsl;
pub mod entity;
pub mod entity_cache;
pub mod hash_index;
pub mod index;
pub mod manager;
pub(crate) mod memory_size;
pub mod metadata;
pub mod segment;
pub mod segment_codec;
pub mod store;
pub mod tokenization;
pub(super) mod visibility_map;

pub use column_block::{read_column_block, write_column_block, ColumnBlockError, ColumnInput};
pub use devx::{NativeHeaderRepairPolicy, QueryResultItem, RedDB, SimilarResult};
pub use entity::{
    CrossRef, EdgeData, EmbeddingSlot, EntityData, EntityId, EntityKind, GraphEdgeKind,
    GraphNodeKind, NodeData, RefType, RowData, SparseVector, TimeSeriesData, TimeSeriesPointKind,
    UnifiedEntity, VectorData, FIRST_USER_ENTITY_ID,
};
pub use index::{
    AdjacencyEntry,
    EdgeDirection,
    // Graph adjacency index
    GraphAdjacencyIndex,
    IndexEvent,
    IndexEventKind,
    IndexStats,
    IndexStatus,
    // Index lifecycle management
    IndexType,
    IntegratedIndexConfig,
    IntegratedIndexManager,
    InvertedIndex,
    MetadataQueryFilter,
    TextSearchResult,
    VectorSearchResult,
};
pub use manager::{LifecycleEvent, ManagerConfig, ManagerStats, SegmentManager};
pub use metadata::{
    Metadata, MetadataFilter as UnifiedMetadataFilter, MetadataStorage, MetadataType,
    MetadataValue, RefTarget,
};
pub use segment::{
    SegmentConfig, SegmentError, SegmentId, SegmentState, SegmentStats, UnifiedSegment,
};
pub use segment_codec::ColumnSemantics;
pub(crate) use store::DeferredStoreWalActions;
pub use store::{StoreError, StoreStats, UnifiedStore, UnifiedStoreConfig};
// Query DSL for fluent multi-modal queries
pub use dsl::{
    Filter as DslFilter, FilterOp, FilterValue, GraphQueryBuilder, HybridQueryBuilder,
    MatchComponents, QueryResult as DslQueryResult, RefQueryBuilder, ScanQueryBuilder, ScoredMatch,
    SortOrder, TableQueryBuilder, TextSearchBuilder, TraversalDirection, VectorQueryBuilder,
    WhereClause, Q,
};
