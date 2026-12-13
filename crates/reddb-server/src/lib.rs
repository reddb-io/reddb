#![allow(clippy::unwrap_used)]
// Structural lints we accept for API design reasons:
#![allow(
    clippy::too_many_arguments,   // complex DB operations legitimately need many params
    clippy::type_complexity,      // internal types with nested generics
    clippy::result_large_err,     // tonic::Status is 176 bytes, can't box it
    clippy::should_implement_trait, // from_str() returns Option, not Result — different semantics
    clippy::new_without_default,  // some constructors have side effects
    clippy::enum_variant_names,   // JoinPhase variants all end in Start by design
    clippy::wrong_self_convention, // to_bytes on Copy types in our serialization
    clippy::len_without_is_empty, // segment structs don't need is_empty
    // Legacy allow for the too_many_lines ratchet (PRD #1252): this crate has
    // many pre-existing functions over the 120-line threshold. The lint bites
    // on new/changed code; remove once those functions are split up.
    clippy::too_many_lines,
    // Legacy allow for the cast_possible_truncation ratchet (PRD #1252): this
    // crate has many pre-existing truncating `as` casts on lengths/offsets and
    // numeric narrowing. The lint bites on new/changed code; remove once those
    // casts become explicit checked conversions.
    clippy::cast_possible_truncation
)]

// Setters that consume a builder and update one field.
macro_rules! builder_methods {
    ($($(#[$doc:meta])* $name:ident($arg:ident: $ty:ty) => $($field:ident).+ = $value:expr;)*) => {
        $(
            $(#[$doc])*
            pub fn $name(mut self, $arg: $ty) -> Self {
                self.$($field).+ = $value;
                self
            }
        )*
    };
}

// Read-only access to private fields. A reference return borrows the field.
macro_rules! accessors {
    ($field:ident: &$ty:ty, $($rest:tt)*) => {
        pub fn $field(&self) -> &$ty { &self.$field }
        accessors! { $($rest)* }
    };
    ($field:ident: $ty:ty, $($rest:tt)*) => {
        pub fn $field(&self) -> $ty { self.$field }
        accessors! { $($rest)* }
    };
    () => {};
}

macro_rules! reject_if {
    ($invalid:expr, $kind:ident, $($message:tt)*) => {
        if $invalid {
            return Err(RedDBError::$kind(format!($($message)*)));
        }
    };
}

macro_rules! query_error {
    ($($message:tt)*) => {
        RedDBError::Query(format!($($message)*))
    };
}

// Evaluate formatting arguments only on the error path.
macro_rules! reject_query_if {
    ($invalid:expr, $($message:tt)*) => {
        if $invalid {
            return Err(query_error!($($message)*));
        }
    };
}

#[cfg(not(target_family = "wasm"))]
pub mod acp;
pub mod ai;
pub mod api;
pub mod application;
pub mod auth;
pub mod backup_bootstrap;
pub mod catalog;
#[cfg(not(target_family = "wasm"))]
pub mod cli;
pub mod cluster;
pub mod crypto;
pub mod document_body;
pub mod document_migration;
pub mod ec;
pub mod engine;
pub(crate) mod entity_render;
pub mod geo;
#[cfg(not(target_family = "wasm"))]
pub mod grpc;
pub mod health;
pub mod index;
mod json_conversion;
pub mod json_field;
pub mod log;
#[cfg(not(target_family = "wasm"))]
pub mod mcp;
pub mod modules;
pub mod notifications;
pub mod operational_bootstrap;
pub mod pager_zone_migration;
pub mod physical;
pub(crate) mod presentation;
pub(crate) mod query_payload_render;
#[cfg(not(target_family = "wasm"))]
pub mod regress;
pub mod replication;
pub(crate) mod reserved_fields;
pub mod rpc_stdio;
pub mod runtime;
pub mod serde_json;
#[cfg(not(target_family = "wasm"))]
pub mod server;
#[cfg(not(target_family = "wasm"))]
pub mod service_cli;
#[cfg(not(target_family = "wasm"))]
mod service_router;
pub mod sqlstate;
pub mod storage;
pub mod streams;
pub mod telemetry;
pub mod transport;
pub mod utils;
#[cfg(not(target_family = "wasm"))]
pub mod wire;

/// Re-export of the shared `reddb-wire` crate.
///
/// `reddb-wire` is the transport-agnostic protocol vocabulary:
/// connection strings, audit-safe sanitizers, RedWire frames/codecs,
/// payloads, topology, and replication wire messages. Exposed here so
/// existing `use reddb::...` callers can reach the shared protocol
/// contracts without a separate dependency.
pub use reddb_wire as wire_proto;

/// Re-export shim for the in-house JSON aggregator + `json!` macro
/// (ADR 0053). Both the `crate::json::{Value, Map, to_vec, ...}`
/// aggregator module and the `crate::json!` macro now live in
/// `reddb-io-types`; this single re-export carries both namespaces so
/// every existing call-site (200+ uses of `crate::json::...` and
/// `crate::json!(...)`) compiles unchanged. Replaces the former
/// `pub mod json;` + local `json.rs` aggregator.
pub use reddb_types::json;

pub mod prelude {
    pub use crate::api::{
        Capability, CapabilitySet, CatalogService, CatalogSnapshot, CollectionStats, DataOps,
        QueryPlanner, RedDBError, RedDBOptions, RedDBResult, SchemaManifest, StorageMode,
        DEFAULT_EXPORT_RETENTION, DEFAULT_SNAPSHOT_RETENTION, REDDB_FORMAT_VERSION,
        REDDB_PROTOCOL_VERSION,
    };
    pub use crate::application::{
        AdminUseCases, EntityUseCases, GraphUseCases, NativeUseCases, RuntimeAdminPort,
        RuntimeEntityPort, RuntimeGraphPort, RuntimeNativePort, RuntimeSchemaPort, SchemaUseCases,
    };
    pub use crate::auth::store::AuthStore;
    pub use crate::auth::{AuthConfig, AuthError, Role as AuthRole};
    pub use crate::catalog::{
        snapshot_store, CatalogModelSnapshot, CollectionDescriptor, CollectionModel, SchemaMode,
    };
    #[allow(deprecated)]
    pub use crate::engine::{EngineInfo, EngineStats, RedDBEngine};
    #[cfg(not(target_family = "wasm"))]
    pub use crate::grpc::{GrpcServerOptions, GrpcTlsOptions, RedDBGrpcServer};
    pub use crate::health::{HealthIssue, HealthProvider, HealthReport, HealthState};
    pub use crate::index::{
        IndexCatalog, IndexCatalogSnapshot, IndexConfig, IndexKind, IndexMetric, IndexRuntime,
        IndexStats,
    };
    pub use crate::physical::{
        ArtifactState, BlockReference, CompactionPolicy, ExportDescriptor, GridLayout,
        ManifestEvent, ManifestEventKind, ManifestPointers, PhysicalAnalyticsJob,
        PhysicalGraphProjection, PhysicalIndexState, PhysicalLayout, PhysicalMetadataFile,
        SnapshotDescriptor, SuperblockHeader, WalPolicy, DEFAULT_MANIFEST_EVENT_HISTORY,
        PHYSICAL_METADATA_PROTOCOL_VERSION,
    };
    pub use crate::runtime::{
        ConnectionPoolConfig, RedDBRuntime, RuntimeConnection, RuntimeFilter, RuntimeFilterValue,
        RuntimeGraphCentralityAlgorithm, RuntimeGraphCentralityResult, RuntimeGraphCentralityScore,
        RuntimeGraphClusteringResult, RuntimeGraphCommunity, RuntimeGraphCommunityAlgorithm,
        RuntimeGraphCommunityResult, RuntimeGraphComponent, RuntimeGraphComponentsMode,
        RuntimeGraphComponentsResult, RuntimeGraphCyclesResult, RuntimeGraphDegreeScore,
        RuntimeGraphDirection, RuntimeGraphEdge, RuntimeGraphHitsResult,
        RuntimeGraphNeighborhoodResult, RuntimeGraphNode, RuntimeGraphPath,
        RuntimeGraphPathAlgorithm, RuntimeGraphPathResult, RuntimeGraphPattern,
        RuntimeGraphProjection, RuntimeGraphTopologicalSortResult, RuntimeGraphTraversalResult,
        RuntimeGraphTraversalStrategy, RuntimeGraphVisit, RuntimeIvfMatch, RuntimeIvfSearchResult,
        RuntimeQueryResult, RuntimeQueryWeights, RuntimeStats, ScanCursor, ScanPage,
    };
    #[cfg(not(target_family = "wasm"))]
    pub use crate::server::{RedDBServer, ServerOptions, ServerReplicationState};
    pub use crate::storage::{
        DeployProfile, StorageDeployPreset, StoragePackaging, StorageProfileSelection,
    };
}

pub use crate::api::{
    tier_wiring, Capability, CapabilitySet, CatalogService, CatalogSnapshot, CollectionStats,
    DataOps, QueryPlanner, RedDBError, RedDBOptions, RedDBResult, SchemaManifest, StorageMode,
    DEFAULT_EXPORT_RETENTION, DEFAULT_SNAPSHOT_RETENTION, REDDB_FORMAT_VERSION,
    REDDB_PROTOCOL_VERSION,
};
pub use crate::application::{
    AdminUseCases, EntityUseCases, GraphUseCases, NativeUseCases, RuntimeAdminPort,
    RuntimeEntityPort, RuntimeGraphPort, RuntimeNativePort, RuntimeSchemaPort, SchemaUseCases,
};
pub use crate::catalog::{
    snapshot_store, CatalogModelSnapshot, CollectionDescriptor, CollectionModel, SchemaMode,
};
#[allow(deprecated)]
pub use crate::engine::{EngineInfo, EngineStats, RedDBEngine};
#[cfg(not(target_family = "wasm"))]
pub use crate::grpc::{GrpcServerOptions, GrpcTlsOptions, RedDBGrpcServer};
pub use crate::health::{HealthIssue, HealthProvider, HealthReport, HealthState};
pub use crate::index::{
    IndexCatalog, IndexCatalogSnapshot, IndexConfig, IndexKind, IndexMetric, IndexRuntime,
    IndexStats,
};
pub use crate::physical::{
    fold_dwb_into_wal_enabled, meta_json_sidecar_enabled, provision_shm, read_shm_header,
    seqn_journal_enabled, seqn_journal_retention, set_fold_dwb_into_wal_enabled,
    set_meta_json_sidecar_enabled, set_seqn_journal_enabled, set_seqn_journal_retention,
    set_shm_provisioning_enabled, shm_path_for, shm_provisioning_enabled, ArtifactState,
    BlockReference, CompactionPolicy, ExportDescriptor, GridLayout, ManifestEvent,
    ManifestEventKind, ManifestPointers, PhysicalAnalyticsJob, PhysicalGraphProjection,
    PhysicalIndexState, PhysicalLayout, PhysicalMetadataFile, ShmHandle, ShmHeader,
    ShmProvisionState, SnapshotDescriptor, SuperblockHeader, WalPolicy,
    DEFAULT_MANIFEST_EVENT_HISTORY, DEFAULT_METADATA_JOURNAL_RETENTION,
    OPT_IN_METADATA_JOURNAL_RETENTION, PHYSICAL_METADATA_PROTOCOL_VERSION, SHM_FILE_SIZE,
    SHM_HEADER_SIZE, SHM_MAGIC, SHM_VERSION,
};
pub use crate::replication::{ReplicationConfig, ReplicationRole};
pub use crate::runtime::impl_ephemeral::{EphemeralError, EphemeralTable, POSITIONAL_ALIAS};
pub use crate::runtime::{
    ConnectionPoolConfig, RedDBRuntime, RuntimeConnection, RuntimeFilter, RuntimeFilterValue,
    RuntimeGraphCentralityAlgorithm, RuntimeGraphCentralityResult, RuntimeGraphCentralityScore,
    RuntimeGraphClusteringResult, RuntimeGraphCommunity, RuntimeGraphCommunityAlgorithm,
    RuntimeGraphCommunityResult, RuntimeGraphComponent, RuntimeGraphComponentsMode,
    RuntimeGraphComponentsResult, RuntimeGraphCyclesResult, RuntimeGraphDegreeScore,
    RuntimeGraphDirection, RuntimeGraphEdge, RuntimeGraphHitsResult,
    RuntimeGraphNeighborhoodResult, RuntimeGraphNode, RuntimeGraphPath, RuntimeGraphPathAlgorithm,
    RuntimeGraphPathResult, RuntimeGraphPattern, RuntimeGraphProjection,
    RuntimeGraphTopologicalSortResult, RuntimeGraphTraversalResult, RuntimeGraphTraversalStrategy,
    RuntimeGraphVisit, RuntimeIvfMatch, RuntimeIvfSearchResult, RuntimeQueryResult,
    RuntimeQueryWeights, RuntimeStats, ScanCursor, ScanPage,
};
#[cfg(not(target_family = "wasm"))]
pub use crate::server::{RedDBServer, ServerOptions, ServerReplicationState};
pub use reddb_file::{TimelineHistory, TimelineId};

pub use crate::storage::*;
