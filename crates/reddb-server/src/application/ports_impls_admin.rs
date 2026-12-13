use super::*;

impl RuntimeAdminPort for RedDBRuntime {
    delegate_runtime_methods! {
        fn set_index_enabled(&self, name: &str, enabled: bool) -> RedDBResult<PhysicalIndexState>;
        fn mark_index_building(&self, name: &str) -> RedDBResult<PhysicalIndexState>;
        fn fail_index(&self, name: &str) -> RedDBResult<PhysicalIndexState>;
        fn mark_index_stale(&self, name: &str) -> RedDBResult<PhysicalIndexState>;
        fn mark_index_ready(&self, name: &str) -> RedDBResult<PhysicalIndexState>;
        fn warmup_index_with_lifecycle(&self, name: &str) -> RedDBResult<PhysicalIndexState>;
        fn rebuild_indexes_with_lifecycle(&self, collection: Option<&str>) -> RedDBResult<Vec<PhysicalIndexState>>;
        fn save_graph_projection(&self, name: impl Into<String>, projection: RuntimeGraphProjection, source: Option<String>) -> RedDBResult<PhysicalGraphProjection>;
        fn mark_graph_projection_materializing(&self, name: &str) -> RedDBResult<PhysicalGraphProjection>;
        fn materialize_graph_projection(&self, name: &str) -> RedDBResult<PhysicalGraphProjection>;
        fn fail_graph_projection(&self, name: &str) -> RedDBResult<PhysicalGraphProjection>;
        fn mark_graph_projection_stale(&self, name: &str) -> RedDBResult<PhysicalGraphProjection>;
        fn save_analytics_job(&self, kind: impl Into<String>, projection_name: Option<String>, metadata: BTreeMap<String, String>) -> RedDBResult<PhysicalAnalyticsJob>;
        fn start_analytics_job(&self, kind: impl Into<String>, projection_name: Option<String>, metadata: BTreeMap<String, String>) -> RedDBResult<PhysicalAnalyticsJob>;
        fn queue_analytics_job(&self, kind: impl Into<String>, projection_name: Option<String>, metadata: BTreeMap<String, String>) -> RedDBResult<PhysicalAnalyticsJob>;
        fn fail_analytics_job(&self, kind: impl Into<String>, projection_name: Option<String>, metadata: BTreeMap<String, String>) -> RedDBResult<PhysicalAnalyticsJob>;
        fn mark_analytics_job_stale(&self, kind: impl Into<String>, projection_name: Option<String>, metadata: BTreeMap<String, String>) -> RedDBResult<PhysicalAnalyticsJob>;
        fn complete_analytics_job(&self, kind: impl Into<String>, projection_name: Option<String>, metadata: BTreeMap<String, String>) -> RedDBResult<PhysicalAnalyticsJob>;
    }
}
