#![allow(clippy::unwrap_used)]
#![allow(dead_code, unused_imports)]
#![allow(
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::result_large_err,
    clippy::should_implement_trait,
    clippy::new_without_default,
    clippy::enum_variant_names,
    clippy::wrong_self_convention,
    clippy::len_without_is_empty,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod acp;
#[cfg(feature = "ai")]
pub mod ai;
pub mod api;
pub mod application;
pub mod auth;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod backup_bootstrap;
#[cfg(all(target_os = "wasi", feature = "http-types"))]
#[path = "server/browser.rs"]
mod browser_rest;
pub mod catalog;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod cli;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod cluster;
pub mod crypto;
pub mod document_body;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod document_migration;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod ec;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod edge_sync;
pub mod engine;
pub(crate) mod entity_render;
pub mod geo;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod grpc;
pub mod health;
pub mod index;
pub mod json_field;
pub mod log;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod mcp;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod modules;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod notifications;
pub mod operational_bootstrap;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod pager_zone_migration;
pub mod physical;
pub(crate) mod presentation;
#[cfg(test)]
pub(crate) use presentation::entity_json::entity_json;
pub(crate) mod query_payload_render;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod regress;
pub mod replication;
pub(crate) mod reserved_fields;
pub mod rpc_stdio;
pub mod runtime;
pub mod serde_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod server;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod server_ports;
#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
mod server_unit_tests;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod service_cli;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
mod service_router;
pub mod sqlstate;
pub mod startup;
pub mod storage;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod streams;
pub mod telemetry;
pub mod transport;
pub mod utils;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod wire;

#[doc = "Protocol authority re-export for connection strings, audit-safe sanitizers, RedWire frames/codecs, payloads, topology, and replication wire messages."]
pub use reddb_wire as wire_proto;

pub const HAS_GEO_H3: bool = cfg!(feature = "geo-h3");
pub const HAS_SIGNED_WRITES: bool = cfg!(feature = "signed-writes");

pub use reddb_types::json;

#[macro_export]
macro_rules! json_map {
    ({ $( $key:literal : $value:expr ),* $(,)? }) => {{
        let mut map = $crate::json::Map::new();
        $( map.insert($key.to_string(), $crate::json!($value)); )*
        map
    }};
}

#[allow(unused_macros)]
macro_rules! bail_if {
    ($cond:expr, $err:expr $(,)?) => {
        if $cond {
            return Err($err);
        }
    };
    ($cond:expr, $variant:ident, $($arg:tt)+) => {
        if $cond {
            return Err($crate::api::RedDBError::$variant(format!($($arg)+)));
        }
    };
}
#[allow(unused_macros)]
macro_rules! bail {
    ($variant:ident, $($arg:tt)+) => {
        return Err($crate::api::RedDBError::$variant(format!($($arg)+)))
    };
}
#[allow(unused_macros)]
macro_rules! err {
    ($variant:ident, $($arg:tt)+) => {
        $crate::api::RedDBError::$variant(format!($($arg)+))
    };
}
pub(crate) use {bail, bail_if, err};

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
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub use crate::ec::{RedDBEcExt, RedDBRuntimeEcExt};
    #[allow(deprecated)]
    pub use crate::engine::{EngineInfo, EngineStats, RedDBEngine};
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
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
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub use crate::server::{RedDBServer, ServerOptions, ServerReplicationState};
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub use crate::server_ports::RedDBRuntimeServerExt;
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
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use crate::ec::{RedDBEcExt, RedDBRuntimeEcExt};
#[allow(deprecated)]
pub use crate::engine::{EngineInfo, EngineStats, RedDBEngine};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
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
    register_allocator_trim_hook, ConnectionPoolConfig, RedDBRuntime, RuntimeConnection,
    RuntimeFilter, RuntimeFilterValue, RuntimeGraphCentralityAlgorithm,
    RuntimeGraphCentralityResult, RuntimeGraphCentralityScore, RuntimeGraphClusteringResult,
    RuntimeGraphCommunity, RuntimeGraphCommunityAlgorithm, RuntimeGraphCommunityResult,
    RuntimeGraphComponent, RuntimeGraphComponentsMode, RuntimeGraphComponentsResult,
    RuntimeGraphCyclesResult, RuntimeGraphDegreeScore, RuntimeGraphDirection, RuntimeGraphEdge,
    RuntimeGraphHitsResult, RuntimeGraphNeighborhoodResult, RuntimeGraphNode, RuntimeGraphPath,
    RuntimeGraphPathAlgorithm, RuntimeGraphPathResult, RuntimeGraphPattern, RuntimeGraphProjection,
    RuntimeGraphTopologicalSortResult, RuntimeGraphTraversalResult, RuntimeGraphTraversalStrategy,
    RuntimeGraphVisit, RuntimeIvfMatch, RuntimeIvfSearchResult, RuntimeQueryResult,
    RuntimeQueryWeights, RuntimeStats, ScanCursor, ScanPage,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use crate::server::{RedDBServer, ServerOptions, ServerReplicationState};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use crate::server_ports::RedDBRuntimeServerExt;
pub use reddb_file::{TimelineHistory, TimelineId};

pub use crate::storage::*;

#[cfg(all(test, not(target_family = "wasm")))]
fn ran_with_test_env(vars: &[(&str, &str)]) -> bool {
    const CHILD: &str = "REDDB_ISOLATED_ENV_TEST";
    let thread = std::thread::current();
    let name = thread.name().expect("");
    if std::env::var(CHILD).as_deref() == Ok(name) {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().expect(""))
        .args(["--exact", name])
        .env(CHILD, name)
        .envs(vars.iter().copied())
        .output()
        .expect("");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success() && stdout.contains("1 passed"));
    true
}
