#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyticalStorageConfig {
    pub columnar: bool,
    pub time_key: String,
    pub order_by_key: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ContractOrigin {
    #[default]
    Explicit,
    Implicit,
    Migrated,
}

impl ContractOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Implicit => "implicit",
            Self::Migrated => "migrated",
        }
    }
}

#[derive(Debug)]
pub struct CollectionContractDecodeError(pub String);

impl std::fmt::Display for CollectionContractDecodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "invalid collection contract: {}", self.0)
    }
}

impl std::error::Error for CollectionContractDecodeError {}

pub fn is_collection_contract_decode_error(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<CollectionContractDecodeError>())
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct DeclaredColumnContract {
    pub name: String,
    pub description: Option<String>,
    pub description_generated: bool,
    pub data_type: String,
    pub sql_type: Option<reddb_types::SqlTypeName>,
    pub not_null: bool,
    pub default: Option<String>,
    pub generated: Option<reddb_rql::schema_expression::SchemaExpression>,
    pub check: Option<reddb_rql::schema_expression::SchemaExpression>,
    pub masking: Option<reddb_types::catalog::ColumnMaskingFunction>,
    pub compress: Option<u8>,
    pub unique: bool,
    pub primary_key: bool,
    pub enum_variants: Vec<String>,
    pub array_element: Option<String>,
    pub decimal_precision: Option<u8>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct CollectionContract {
    pub name: String,
    pub description: Option<String>,
    pub description_generated: bool,
    pub declared_model: crate::catalog::CollectionModel,
    pub schema_mode: crate::catalog::SchemaMode,
    pub origin: ContractOrigin,
    pub version: u32,
    pub created_at_unix_ms: u128,
    pub updated_at_unix_ms: u128,
    pub default_ttl_ms: Option<u64>,
    pub vector_dimension: Option<usize>,
    pub vector_metric: Option<reddb_types::distance::DistanceMetric>,
    pub vector_index_strategy: reddb_types::catalog::VectorIndexStrategy,
    pub context_index_fields: Vec<String>,
    pub declared_columns: Vec<DeclaredColumnContract>,
    pub table_def: Option<reddb_types::TableDef>,
    pub timestamps_enabled: bool,
    pub context_index_enabled: bool,
    pub metrics_raw_retention_ms: Option<u64>,
    pub pg_publications: Vec<String>,
    pub metrics_rollup_policies: Vec<String>,
    pub metrics_tenant_identity: Option<String>,
    pub metrics_namespace: Option<String>,
    pub append_only: bool,
    pub subscriptions: Vec<crate::catalog::SubscriptionDescriptor>,
    pub analytics_config: Vec<crate::catalog::AnalyticsViewDescriptor>,
    pub session_key: Option<String>,
    pub session_gap_ms: Option<u64>,
    pub retention_duration_ms: Option<u64>,
    pub retention_column: Option<String>,
    pub analytical_storage: Option<crate::catalog::AnalyticalStorageConfig>,
    pub graph_contract: Option<super::GraphContract>,
    pub ai_policy: Option<crate::catalog::AiPolicy>,
    pub stream_config: Option<crate::catalog::StreamConfig>,
}

impl CollectionContract {
    pub fn effective_stream_config(&self) -> crate::catalog::StreamConfig {
        self.stream_config.clone().unwrap_or_default()
    }
    pub fn profile_name(&self) -> &'static str {
        self.declared_model.profile_name()
    }

    pub fn is_ledger(&self) -> bool {
        self.declared_model.is_ledger()
    }

    pub fn is_vector_turbo(&self) -> bool {
        self.declared_model == crate::catalog::CollectionModel::Vector
            && self.vector_index_strategy == reddb_types::catalog::VectorIndexStrategy::Turbo
    }

    pub fn active_traits(&self) -> Vec<&'static str> {
        let mut traits = Vec::new();
        if self
            .ai_policy
            .as_ref()
            .is_some_and(|policy| !policy.is_empty())
        {
            traits.push("ai");
        }
        if self.append_only || self.is_ledger() {
            traits.push("append_only");
        }
        if self
            .analytical_storage
            .as_ref()
            .is_some_and(|cfg| cfg.columnar)
        {
            traits.push("columnar");
        }
        if !self.subscriptions.is_empty() {
            traits.push("events");
        }
        if self.analytical_storage.is_some() {
            traits.push("hypertable");
        }
        if self.retention_duration_ms.is_some()
            || self.metrics_raw_retention_ms.is_some()
            || self
                .stream_config
                .as_ref()
                .is_some_and(|cfg| cfg.max_events.is_some() || cfg.max_bytes.is_some())
        {
            traits.push("retention");
        }
        if self.stream_config.as_ref().is_some_and(|cfg| {
            matches!(
                cfg.cleanup_policy,
                crate::catalog::StreamCleanupPolicy::Compact
                    | crate::catalog::StreamCleanupPolicy::CompactDelete
            )
        }) {
            traits.push("compaction");
        }
        if self.default_ttl_ms.is_some() {
            traits.push("ttl");
        }
        if self.is_vector_turbo() {
            traits.push("turbo");
        }
        traits
    }
}
