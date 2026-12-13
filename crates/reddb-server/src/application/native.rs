use std::collections::BTreeMap;

use crate::application::ports::RuntimeNativePort;
use crate::health::HealthReport;
use crate::physical::{ExportDescriptor, ManifestEvent, PhysicalMetadataFile, SnapshotDescriptor};
use crate::storage::engine::PhysicalFileHeader;
use crate::storage::unified::devx::{
    NativeVectorArtifactBatchInspection, NativeVectorArtifactInspection, PhysicalAuthorityStatus,
};
use crate::storage::unified::store::{
    NativeCatalogSummary, NativeManifestSummary, NativeMetadataStateSummary, NativePhysicalState,
    NativeRecoverySummary, NativeRegistrySummary, NativeVectorArtifactPageSummary,
};
use crate::RedDBResult;

#[derive(Debug, Clone)]
pub struct InspectNativeArtifactInput {
    pub collection: String,
    pub artifact_kind: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeReadiness {
    pub query: bool,
    pub query_serverless: bool,
    pub write: bool,
    pub write_serverless: bool,
    pub repair: bool,
    pub repair_serverless: bool,
}

pub struct NativeUseCases<'a, P: ?Sized> {
    runtime: &'a P,
}

impl<'a, P: RuntimeNativePort + ?Sized> NativeUseCases<'a, P> {
    pub fn new(runtime: &'a P) -> Self {
        Self { runtime }
    }

    delegate_use_case_methods! {
        pub fn collection_roots(&self) -> RedDBResult<BTreeMap<String, u64>>;
        pub fn health => health_report(&self) -> HealthReport;
        pub fn health_from_catalog => health_report_from_catalog(&self, catalog: &crate::catalog::CatalogModelSnapshot) -> HealthReport;
        pub fn snapshots(&self) -> RedDBResult<Vec<SnapshotDescriptor>>;
        pub fn exports(&self) -> RedDBResult<Vec<ExportDescriptor>>;
        pub fn physical_metadata(&self) -> RedDBResult<PhysicalMetadataFile>;
        pub fn manifest_events_filtered(&self, collection: Option<&str>, kind: Option<&str>, since_snapshot: Option<u64>) -> RedDBResult<Vec<ManifestEvent>>;
        pub fn create_snapshot(&self) -> RedDBResult<SnapshotDescriptor>;
        pub fn create_export(&self, name: String) -> RedDBResult<ExportDescriptor>;
        pub fn checkpoint(&self) -> RedDBResult<()>;
        pub fn apply_retention_policy(&self) -> RedDBResult<()>;
        pub fn run_maintenance(&self) -> RedDBResult<()>;
        pub fn native_header(&self) -> RedDBResult<PhysicalFileHeader>;
        pub fn native_collection_roots(&self) -> RedDBResult<BTreeMap<String, u64>>;
        pub fn native_manifest_summary(&self) -> RedDBResult<NativeManifestSummary>;
        pub fn native_registry_summary(&self) -> RedDBResult<NativeRegistrySummary>;
        pub fn native_recovery_summary(&self) -> RedDBResult<NativeRecoverySummary>;
        pub fn native_catalog_summary(&self) -> RedDBResult<NativeCatalogSummary>;
        pub fn native_physical_state(&self) -> RedDBResult<NativePhysicalState>;
        pub fn native_vector_artifact_pages(&self) -> RedDBResult<Vec<NativeVectorArtifactPageSummary>>;
        pub fn inspect_vector_artifacts => inspect_native_vector_artifacts(&self) -> RedDBResult<NativeVectorArtifactBatchInspection>;
        pub fn warmup_vector_artifacts => warmup_native_vector_artifacts(&self) -> RedDBResult<NativeVectorArtifactBatchInspection>;
        pub fn native_header_repair_policy(&self) -> RedDBResult<String>;
        pub fn repair_native_header_from_metadata(&self) -> RedDBResult<String>;
        pub fn rebuild_physical_metadata_from_native_state(&self) -> RedDBResult<bool>;
        pub fn repair_native_physical_state_from_metadata(&self) -> RedDBResult<bool>;
        pub fn native_metadata_state_summary(&self) -> RedDBResult<NativeMetadataStateSummary>;
        pub fn physical_authority_status(&self) -> PhysicalAuthorityStatus;
        pub fn validate_current_serverless_generation(&self) -> RedDBResult<()>;
        pub fn readiness_from_health(&self, report: &HealthReport) -> RuntimeReadiness;
    }

    pub fn inspect_vector_artifact(
        &self,
        input: InspectNativeArtifactInput,
    ) -> RedDBResult<NativeVectorArtifactInspection> {
        self.runtime
            .inspect_native_vector_artifact(&input.collection, input.artifact_kind.as_deref())
    }

    pub fn warmup_vector_artifact(
        &self,
        input: InspectNativeArtifactInput,
    ) -> RedDBResult<NativeVectorArtifactInspection> {
        self.runtime
            .warmup_native_vector_artifact(&input.collection, input.artifact_kind.as_deref())
    }

    pub fn readiness(&self) -> RuntimeReadiness {
        self.readiness_from_health(&self.health())
    }
}
