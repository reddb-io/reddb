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
pub mod ts_block_summary;
pub(super) mod visibility_map;

pub use bitmap_index::{BitmapColumnIndex, BitmapIndexManager, BitmapIndexStats};
pub use column_block::{
    read_column_block, read_column_block_projected, write_column_block, ColumnBlockError,
    ColumnInput, DecodedColumn, DecodedColumnBlock, GranuleBloom, GranuleIndex, GranuleStats,
    COLUMN_BLOCK_MAGIC, COLUMN_BLOCK_VERSION_V1,
};
pub use context_index::{ContextIndex, ContextIndexStats, ContextPosting, ContextSearchHit};
pub use devx::{
    BatchBuilder, BatchResult, DevXError, EdgeBuilder, IndexConfig, LinkedEntity,
    MetadataFilter as DevXMetadataFilter, NativeHeaderRepairPolicy,
    NativeVectorArtifactBatchInspection, NativeVectorArtifactInspection, NodeBuilder, NodeRef,
    PhysicalAuthorityStatus, Preprocessor, PropertyFilter, QueryBuilder, QueryResult,
    QueryResultItem, RedDB, RowBuilder, SimilarResult, TableRef, VectorBuilder, VectorRef,
};
pub use dsl::{
    Filter as DslFilter, FilterOp, FilterValue, GraphQueryBuilder, HybridQueryBuilder,
    MatchComponents, QueryResult as DslQueryResult, RefQueryBuilder, ScanQueryBuilder, ScoredMatch,
    SortOrder, TableQueryBuilder, TextSearchBuilder, TraversalDirection, VectorQueryBuilder,
    WhereClause, Q,
};
pub use entity::{
    CrossRef, EdgeData, EmbeddingSlot, EntityData, EntityId, EntityKind, GraphEdgeKind,
    GraphNodeKind, NodeData, RefType, RowData, SparseVector, TimeSeriesData, TimeSeriesPointKind,
    UnifiedEntity, VectorData, FIRST_USER_ENTITY_ID,
};
pub use hash_index::{
    HashIndex, HashIndexConfig, HashIndexError, HashIndexManager, HashIndexStats,
};
pub use index::{
    AdjacencyEntry, EdgeDirection, GraphAdjacencyIndex, IndexEvent, IndexEventKind, IndexStats,
    IndexStatus, IndexType, IntegratedIndexConfig, IntegratedIndexManager, InvertedIndex,
    MetadataQueryFilter, TextSearchResult, VectorSearchResult,
};
pub use manager::{LifecycleEvent, ManagerConfig, ManagerStats, SegmentManager};
pub use metadata::{
    Metadata, MetadataFilter as UnifiedMetadataFilter, MetadataStorage, MetadataType,
    MetadataValue, RefTarget, TypedColumn,
};
pub use segment::{
    ColZone, SegmentConfig, SegmentError, SegmentId, SegmentState, SegmentStats, UnifiedSegment,
    ZoneColPred, ZoneColPredKind,
};
pub use segment_codec::{select_codecs, ColumnSemantics};
pub(crate) use store::DeferredStoreWalActions;
pub use store::{StoreError, StoreStats, UnifiedStore, UnifiedStoreConfig};
pub use ts_block_summary::{
    ClosedBlockSummary, LazyTsBlockSummary, TieBreakOrder, TsBlockTopKStats, TsTopKEntry,
    TS_BLOCK_ROWS,
};
