use super::*;
use crate::replication::cdc::ChangeOperation;
use crate::runtime::batch_insert::{
    insert_receipt_by_digest, lookup_receipt_by_digest, unix_time_ms, BatchTransaction,
    RECEIPT_COLLECTION,
};
use crate::storage::timeseries::retention::DownsamplePolicy;
use prost::Message;
use reddb_types::encoding::hex;
use std::collections::{HashMap, HashSet};

// Prometheus Remote Write uses this exact NaN payload as a staleness marker.
const PROMETHEUS_STALE_MARKER_BITS: u64 = 0x7ff0_0000_0000_0002;

fn is_prometheus_stale_marker(value: f64) -> bool {
    value.to_bits() == PROMETHEUS_STALE_MARKER_BITS
}

#[derive(Clone, PartialEq, Message)]
struct PromWriteRequest {
    #[prost(message, repeated, tag = "1")]
    timeseries: Vec<PromTimeSeries>,
}

#[derive(Clone, PartialEq, Message)]
struct PromTimeSeries {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<PromLabel>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<PromSample>,
    #[prost(message, repeated, tag = "4")]
    histograms: Vec<PromNativeHistogram>,
}

#[derive(Clone, PartialEq, Message)]
struct PromNativeHistogram {}

#[derive(Clone, PartialEq, Message)]
struct PromLabel {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
struct PromSample {
    #[prost(double, tag = "1")]
    value: f64,
    #[prost(int64, tag = "2")]
    timestamp: i64,
}

struct DecodedMetricBatch {
    entities: Vec<UnifiedEntity>,
    stats: MetricBatchStats,
}

struct MetricBatchStats {
    accepted_series: u64,
    accepted_samples: u64,
    rejected_series: u64,
    rejected_samples: u64,
    cardinality_budget_rejected_series: u64,
}

impl MetricBatchStats {
    fn record(self, runtime: &RedDBRuntime) {
        runtime.record_metrics_ingest(
            self.accepted_samples,
            self.accepted_series,
            self.rejected_samples,
            self.rejected_series,
        );
        if self.cardinality_budget_rejected_series > 0 {
            runtime.record_metrics_cardinality_budget_rejections(
                self.cardinality_budget_rejected_series,
            );
        }
    }
}

#[derive(Debug)]
struct PromSelector {
    metric: String,
    matchers: Vec<PromLabelMatcher>,
}

#[derive(Debug)]
enum PromExpression {
    Scalar(f64),
    Selector(PromSelector),
    RangeFunction {
        function: PromRangeFunction,
        selector: PromSelector,
        window_ns: u64,
    },
    Aggregate {
        op: PromAggregateOp,
        grouping: PromGrouping,
        expression: Box<PromExpression>,
    },
    HistogramQuantile {
        quantile: f64,
        expression: Box<PromExpression>,
    },
    Arithmetic {
        op: PromArithmeticOp,
        left: Box<PromExpression>,
        right: Box<PromExpression>,
    },
}

#[derive(Debug, Clone, Copy)]
enum PromRangeFunction {
    Rate,
    IRate,
    Increase,
    OverTime(PromAggregateOp),
}

#[derive(Debug, Clone, Copy)]
enum PromAggregateOp {
    Sum,
    Avg,
    Min,
    Max,
    Count,
}

#[derive(Debug)]
enum PromGrouping {
    None,
    By(Vec<String>),
    Without(Vec<String>),
}

#[derive(Debug, Clone, Copy)]
enum PromArithmeticOp {
    Add,
    Sub,
    Mul,
    Div,
}

enum PromInstantEval {
    Scalar(f64),
    Vector(Vec<PromVectorSample>),
}

enum PromRangeEval {
    Scalar(f64),
    Matrix(Vec<PromRangeSeries>),
}

#[derive(Debug)]
struct PromLabelMatcher {
    name: String,
    op: PromLabelMatcherOp,
    value: String,
}

#[derive(Debug, Clone, Copy)]
enum PromLabelMatcherOp {
    Equal,
    NotEqual,
}

#[derive(Debug, Clone)]
struct PromVectorSample {
    labels: BTreeMap<String, String>,
    timestamp_ns: u64,
    value: f64,
}

#[derive(Debug, Clone)]
struct PromRangeSeries {
    labels: BTreeMap<String, String>,
    values: Vec<PromRangeValue>,
}

#[derive(Debug, Clone, Copy)]
struct PromRangeValue {
    timestamp_ns: u64,
    value: f64,
}

#[derive(Debug, Clone, Copy)]
struct PromQueryRange {
    start_ns: u64,
    end_ns: u64,
    step_ns: u64,
}

const MAX_PROM_WINDOW_WORK: usize = 50_000_000;

#[derive(Debug, Clone)]
struct MetricsRequestScope {
    tenant: String,
    namespace: String,
    allowed_collections: Option<HashSet<String>>,
}

impl MetricsRequestScope {
    fn allows_collection(&self, name: &str) -> bool {
        self.allowed_collections
            .as_ref()
            .is_none_or(|allowed| allowed.contains(name))
    }

    fn with_allowed_collections(mut self, allowed_collections: Option<HashSet<String>>) -> Self {
        self.allowed_collections = allowed_collections;
        self
    }
}

fn evaluate_metrics_collection_access(
    auth_store: &crate::auth::AuthStore,
    policy_refs: &[&crate::auth::policies::Policy],
    action: &str,
    scope_decision: &crate::auth::policies::Decision,
    tenant: &str,
    collection: &str,
    ctx: &crate::auth::policies::EvalContext,
    role: crate::auth::Role,
) -> bool {
    use crate::auth::enforcement_mode::{legacy_rbac_decision, PolicyEnforcementMode};
    use crate::auth::policies::{evaluate, Decision, ResourceRef};

    if matches!(scope_decision, Decision::Deny { .. }) {
        return false;
    }

    let mut allowed = matches!(
        scope_decision,
        Decision::Allow { .. } | Decision::AdminBypass
    );

    let candidates: &[(&str, &str)] = if collection == tenant {
        &[("table", collection), ("collection", collection)]
    } else {
        &[
            ("metrics", collection),
            ("table", collection),
            ("collection", collection),
        ]
    };

    for &(kind, name) in candidates {
        let resource = ResourceRef::new(kind, name).with_tenant(tenant.to_string());
        match evaluate(policy_refs, action, &resource, ctx) {
            Decision::Deny { .. } => return false,
            Decision::Allow { .. } | Decision::AdminBypass => allowed = true,
            Decision::DefaultDeny => {}
        }
    }

    if allowed {
        true
    } else {
        match auth_store.enforcement_mode() {
            PolicyEnforcementMode::LegacyRbac => legacy_rbac_decision(role, action),
            PolicyEnforcementMode::PolicyOnly => false,
        }
    }
}

impl RedDBServer {
    fn metrics_request_scope(
        &self,
        headers: &BTreeMap<String, String>,
        default_namespace: &str,
    ) -> RedDBResult<(
        MetricsRequestScope,
        Option<super::handlers_auth::AuthCaller>,
    )> {
        let requested_tenant = headers
            .get("x-reddb-tenant")
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.trim().to_string());
        let caller = super::handlers_auth::resolve_auth_caller(self, headers);
        let tenant = match caller.as_ref() {
            Some(caller) if caller.id.tenant.is_some() => {
                let credential_tenant = caller.id.tenant.clone().expect("checked tenant");
                if requested_tenant
                    .as_deref()
                    .is_some_and(|tenant| tenant != credential_tenant)
                {
                    return Err(RedDBError::ReadOnly(format!(
                        "credential tenant `{credential_tenant}` cannot select another metrics tenant"
                    )));
                }
                credential_tenant
            }
            Some(caller) => {
                let tenant = requested_tenant
                    .or_else(crate::runtime::impl_core::current_tenant)
                    .unwrap_or_else(|| "default".to_string());
                if headers.contains_key("x-reddb-tenant") {
                    let auth_store = self.auth_store.as_ref().ok_or_else(|| {
                        RedDBError::ReadOnly("metrics tenant selection requires auth".to_string())
                    })?;
                    let resource = crate::auth::policies::ResourceRef::new("metrics", &tenant)
                        .with_tenant(tenant.clone());
                    let ctx = auth_store.eval_context_for_principal(
                        &caller.id,
                        caller.role,
                        Some(tenant.clone()),
                    );
                    if !auth_store.check_policy_authz_with_role(
                        &caller.id,
                        "metrics:cross-tenant",
                        &resource,
                        &ctx,
                        caller.role,
                    ) {
                        return Err(RedDBError::ReadOnly(format!(
                            "policy denied metrics:cross-tenant on metrics:{tenant}"
                        )));
                    }
                }
                tenant
            }
            None => requested_tenant
                .or_else(crate::runtime::impl_core::current_tenant)
                .unwrap_or_else(|| "default".to_string()),
        };
        let namespace = headers
            .get("x-reddb-namespace")
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.trim().to_string())
            .unwrap_or_else(|| default_namespace.to_string());
        Ok((
            MetricsRequestScope {
                tenant,
                namespace,
                allowed_collections: None,
            },
            caller,
        ))
    }

    fn authorize_metrics_read(
        &self,
        caller: Option<&super::handlers_auth::AuthCaller>,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<Option<HashSet<String>>> {
        use crate::auth::enforcement_mode::{legacy_rbac_decision, PolicyEnforcementMode};
        use crate::auth::policies::{evaluate, Decision, ResourceRef};

        if crate::runtime::execution_context::VisitorInsert::active() {
            return Err(RedDBError::ReadOnly(
                "visitor operation denied by IAM policy".to_string(),
            ));
        }

        let Some(auth_store) = self.auth_store.as_ref() else {
            return Ok(None);
        };
        let Some(caller) = caller else {
            if auth_store.is_enabled() && auth_store.config().require_auth {
                return Err(RedDBError::ReadOnly(
                    "authentication required for metrics query".to_string(),
                ));
            }
            return Ok(None);
        };
        if !caller.role.can_read() {
            return Err(RedDBError::ReadOnly(format!(
                "principal=`{}` role=`{:?}` cannot select metrics",
                caller.id, caller.role
            )));
        }

        let policies = auth_store.effective_policies(&caller.id);
        let policy_refs: Vec<&crate::auth::policies::Policy> =
            policies.iter().map(AsRef::as_ref).collect();
        let ctx = auth_store.eval_context_for_principal(
            &caller.id,
            caller.role,
            Some(scope.tenant.clone()),
        );
        let scope_resource =
            ResourceRef::new("metrics", &scope.tenant).with_tenant(scope.tenant.clone());
        let scope_decision = evaluate(&policy_refs, "select", &scope_resource, &ctx);
        if matches!(scope_decision, Decision::Deny { .. }) {
            return Err(RedDBError::ReadOnly(format!(
                "policy denied select on metrics:{}",
                scope.tenant
            )));
        }

        let metrics_collections: Vec<String> = self
            .runtime
            .db()
            .collection_contracts()
            .into_iter()
            .filter(|contract| contract.declared_model == CollectionModel::METRICS)
            .map(|contract| contract.name)
            .collect();

        if metrics_collections.is_empty() {
            let allowed = match scope_decision {
                Decision::Allow { .. } | Decision::AdminBypass => true,
                Decision::Deny { .. } => false,
                Decision::DefaultDeny => match auth_store.enforcement_mode() {
                    PolicyEnforcementMode::LegacyRbac => {
                        legacy_rbac_decision(caller.role, "select")
                    }
                    PolicyEnforcementMode::PolicyOnly => false,
                },
            };
            return if allowed {
                Ok(Some(HashSet::new()))
            } else {
                Err(RedDBError::ReadOnly(format!(
                    "policy denied select on metrics:{}",
                    scope.tenant
                )))
            };
        }

        let mut allowed = HashSet::new();
        for collection in metrics_collections {
            if evaluate_metrics_collection_access(
                auth_store,
                &policy_refs,
                "select",
                &scope_decision,
                &scope.tenant,
                &collection,
                &ctx,
                caller.role,
            ) {
                allowed.insert(collection);
            }
        }
        if allowed.is_empty() {
            return Err(RedDBError::ReadOnly(format!(
                "policy denied select on metrics:{}",
                scope.tenant
            )));
        }
        Ok(Some(allowed))
    }

    fn authorize_metrics_write_scope(
        &self,
        caller: Option<&super::handlers_auth::AuthCaller>,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<()> {
        use crate::auth::policies::{evaluate, Decision, ResourceRef};

        if crate::runtime::execution_context::VisitorInsert::active() {
            return Err(RedDBError::ReadOnly(
                "visitor operation denied by IAM policy".to_string(),
            ));
        }

        let Some(auth_store) = self.auth_store.as_ref() else {
            return Ok(());
        };
        let Some(caller) = caller else {
            if auth_store.is_enabled() && auth_store.config().require_auth {
                return Err(RedDBError::ReadOnly(
                    "authentication required for metrics write".to_string(),
                ));
            }
            return Ok(());
        };
        if !caller.role.can_write() {
            return Err(RedDBError::ReadOnly(format!(
                "principal=`{}` role=`{:?}` cannot insert metrics",
                caller.id, caller.role
            )));
        }

        let policies = auth_store.effective_policies(&caller.id);
        let policy_refs: Vec<&crate::auth::policies::Policy> =
            policies.iter().map(AsRef::as_ref).collect();
        let ctx = auth_store.eval_context_for_principal(
            &caller.id,
            caller.role,
            Some(scope.tenant.clone()),
        );
        let scope_resource =
            ResourceRef::new("metrics", &scope.tenant).with_tenant(scope.tenant.clone());
        if matches!(
            evaluate(&policy_refs, "insert", &scope_resource, &ctx),
            Decision::Deny { .. }
        ) {
            return Err(RedDBError::ReadOnly(format!(
                "policy denied insert on metrics:{}",
                scope.tenant
            )));
        }
        Ok(())
    }

    fn authorize_metrics_write_collection(
        &self,
        caller: Option<&super::handlers_auth::AuthCaller>,
        scope: &MetricsRequestScope,
        collection: &str,
    ) -> RedDBResult<()> {
        use crate::auth::policies::{evaluate, ResourceRef};

        let Some(auth_store) = self.auth_store.as_ref() else {
            return Ok(());
        };
        let Some(caller) = caller else {
            if auth_store.is_enabled() && auth_store.config().require_auth {
                return Err(RedDBError::ReadOnly(
                    "authentication required for metrics write".to_string(),
                ));
            }
            return Ok(());
        };
        if !caller.role.can_write() {
            return Err(RedDBError::ReadOnly(format!(
                "principal=`{}` role=`{:?}` cannot insert into metrics collection `{collection}`",
                caller.id, caller.role
            )));
        }

        let policies = auth_store.effective_policies(&caller.id);
        let policy_refs: Vec<&crate::auth::policies::Policy> =
            policies.iter().map(AsRef::as_ref).collect();
        let ctx = auth_store.eval_context_for_principal(
            &caller.id,
            caller.role,
            Some(scope.tenant.clone()),
        );
        let scope_resource =
            ResourceRef::new("metrics", &scope.tenant).with_tenant(scope.tenant.clone());
        let scope_decision = evaluate(&policy_refs, "insert", &scope_resource, &ctx);
        if evaluate_metrics_collection_access(
            auth_store,
            &policy_refs,
            "insert",
            &scope_decision,
            &scope.tenant,
            collection,
            &ctx,
            caller.role,
        ) {
            Ok(())
        } else {
            Err(RedDBError::ReadOnly(format!(
                "policy denied insert on metrics collection `{collection}` for tenant `{}`",
                scope.tenant
            )))
        }
    }

    fn prometheus_read_scope(
        &self,
        headers: &BTreeMap<String, String>,
    ) -> RedDBResult<MetricsRequestScope> {
        let (scope, caller) = self.metrics_request_scope(headers, "default")?;
        let allowed = self.authorize_metrics_read(caller.as_ref(), &scope)?;
        Ok(scope.with_allowed_collections(allowed))
    }

    pub(crate) fn handle_prometheus_labels(
        &self,
        headers: &BTreeMap<String, String>,
        query: &BTreeMap<String, String>,
        label: Option<&str>,
    ) -> HttpResponse {
        let scope = match self.prometheus_read_scope(headers) {
            Ok(scope) => scope,
            Err(err) => return prometheus_error_response(403, "forbidden", err.to_string()),
        };
        if label.is_some_and(|name| !valid_label_name(name)) {
            return prometheus_error_response(400, "bad_data", "invalid label name");
        }
        let params = match PromLabelQuery::parse(query) {
            Ok(params) => params,
            Err(err) => return prometheus_error_response(400, "bad_data", err),
        };
        self.runtime
            .record_metrics_tenant_activity(&scope.tenant, &scope.namespace, "labels");
        const MAX_RESULTS: usize = 10_000;
        let mut values = std::collections::BTreeSet::new();
        for contract in self.runtime.db().collection_contracts() {
            if contract.declared_model != CollectionModel::METRICS
                || !scope.allows_collection(&contract.name)
            {
                continue;
            }
            let visit = |point: &crate::storage::TimeSeriesData| {
                if values.len() > MAX_RESULTS
                    || !(params.start..=params.end).contains(&point.timestamp_ns)
                    || !point_in_metrics_scope(point, &scope)
                {
                    return;
                }
                let mut labels = prometheus_labels_for_point(point);
                if !params.selectors.is_empty()
                    && !params.selectors.iter().any(|s| {
                        (s.metric.is_empty() || s.metric == point.metric)
                            && selector_matches(s, &labels)
                    })
                {
                    return;
                }
                if let Some(name) = label {
                    if let Some(value) = labels.remove(name) {
                        values.insert(value);
                    }
                } else {
                    values.extend(labels.into_keys());
                }
                while params.limit != 0 && values.len() > params.limit {
                    values.pop_last();
                }
            };
            if let Err(err) = for_each_visible_metrics_point(
                &self.runtime,
                &contract.name,
                Some((params.start, params.end)),
                visit,
            ) {
                return prometheus_query_error_response(err);
            }
            if values.len() > MAX_RESULTS {
                return prometheus_error_response(
                    422,
                    "execution",
                    "more than 10000 label results, narrow match[] or set a limit",
                );
            }
        }
        let data = JsonValue::Array(values.into_iter().map(JsonValue::String).collect());
        json_response(200, crate::json!({"status": "success", "data": data}))
    }

    pub(crate) fn handle_prometheus_query(
        &self,
        headers: &BTreeMap<String, String>,
        query: &BTreeMap<String, String>,
        body: Option<Vec<u8>>,
    ) -> HttpResponse {
        let scope = match self.prometheus_read_scope(headers) {
            Ok(scope) => scope,
            Err(err) => return prometheus_error_response(403, "forbidden", err.to_string()),
        };
        self.runtime
            .record_metrics_tenant_activity(&scope.tenant, &scope.namespace, "query");
        let raw_query = match prometheus_query_param(query, body.as_deref()) {
            Ok(query) => query,
            Err(err) => return prometheus_error_response(400, "bad_data", err),
        };
        let expression = match parse_prom_expression(&raw_query) {
            Ok(expression) => expression,
            Err(err) => return prometheus_error_response(422, "bad_data", err),
        };

        let eval_time_ns = match prometheus_optional_param(query, body.as_deref(), "time") {
            Ok(Some(raw)) => match parse_prom_timestamp_ns(&raw) {
                Ok(time) => Some(time),
                Err(err) => return prometheus_error_response(400, "bad_data", err),
            },
            Ok(None) => None,
            Err(err) => return prometheus_error_response(400, "bad_data", err),
        };
        match self.prometheus_eval_instant(expression, eval_time_ns, &scope) {
            Ok(PromInstantEval::Vector(samples)) => prometheus_vector_response(samples),
            Ok(PromInstantEval::Scalar(value)) => prometheus_scalar_response(value),
            Err(err) => prometheus_query_error_response(err),
        }
    }

    pub(crate) fn handle_prometheus_query_range(
        &self,
        headers: &BTreeMap<String, String>,
        query: &BTreeMap<String, String>,
        body: Option<Vec<u8>>,
    ) -> HttpResponse {
        let scope = match self.prometheus_read_scope(headers) {
            Ok(scope) => scope,
            Err(err) => return prometheus_error_response(403, "forbidden", err.to_string()),
        };
        self.runtime
            .record_metrics_tenant_activity(&scope.tenant, &scope.namespace, "query_range");
        let raw_query = match prometheus_required_param(query, body.as_deref(), "query") {
            Ok(query) => query,
            Err(err) => return prometheus_error_response(400, "bad_data", err),
        };
        let expression = match parse_prom_expression(&raw_query) {
            Ok(expression) => expression,
            Err(err) => return prometheus_error_response(422, "bad_data", err),
        };
        let range = match parse_prom_query_range(query, body.as_deref()) {
            Ok(range) => range,
            Err(err) => return prometheus_error_response(400, "bad_data", err),
        };

        let mut window_work_left = MAX_PROM_WINDOW_WORK;
        match self.prometheus_eval_range(expression, range, &scope, &mut window_work_left) {
            Ok(PromRangeEval::Matrix(series)) => prometheus_matrix_response(series),
            Ok(PromRangeEval::Scalar(value)) => prometheus_scalar_response(value),
            Err(err) => prometheus_query_error_response(err),
        }
    }

    pub(crate) fn handle_prometheus_remote_write(
        &self,
        query: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let request_bytes = body.len();
        match self.ingest_prometheus_remote_write(query, headers, body) {
            Ok(()) => HttpResponse {
                status: 204,
                body: Vec::new().into(),
                content_type: "text/plain",
                extra_headers: Vec::new(),
            },
            Err(err) => {
                let (status, msg) = map_runtime_error(&err);
                if status == 500 {
                    tracing::error!(
                        operation = "prometheus_remote_write",
                        status,
                        request_bytes,
                        error = %err,
                        "metrics write failed"
                    );
                    json_error(status, "Metrics write failed. Check the RedDB server logs.")
                } else {
                    json_error(status, msg)
                }
            }
        }
    }

    fn ingest_prometheus_remote_write(
        &self,
        query: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> RedDBResult<()> {
        let (mut scope, caller) = self.metrics_request_scope(headers, "default")?;
        self.authorize_metrics_write_scope(caller.as_ref(), &scope)?;
        validate_remote_write_headers(headers)?;
        let policy = self.runtime.validated_request_commit_policy(None)?;
        let collection = resolve_metrics_collection(&self.runtime, query)?;
        self.authorize_metrics_write_collection(caller.as_ref(), &scope, &collection)?;
        let contract = self
            .runtime
            .db()
            .collection_contract(&collection)
            .ok_or_else(|| RedDBError::NotFound(collection.clone()))?;
        if contract.declared_model != CollectionModel::METRICS {
            return Err(RedDBError::Query(format!(
                "collection '{collection}' is not a metrics collection"
            )));
        }
        if headers
            .get("x-reddb-namespace")
            .filter(|value| !value.trim().is_empty())
            .is_none()
        {
            if let Some(default_namespace) = contract.metrics_namespace.as_deref() {
                scope.namespace = default_namespace.to_string();
            }
        }

        if let Some(coord) = self.runtime.cluster_coordinator() {
            let write = reddb_grpc_proto::supervisor::ClusterMetricsWrite {
                tenant: scope.tenant,
                namespace: scope.namespace,
                snappy_write_request: body,
            };
            return coord
                .execute_metrics_write(&collection, write, false)
                .map(|_| ());
        }
        let decoded = decompress_remote_write(&body)?;
        self.runtime
            .check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let store = self.runtime.db().store();
        let publication = self
            .runtime
            .primary_replication()
            .is_some()
            .then(|| store.vault_publication_lock.lock());
        let replication_lsn = self.runtime.next_logical_transaction_lsn()?;
        let receipt_key = replication_lsn.map(|_| {
            prometheus_receipt_key(&collection, contract.created_at_unix_ms, &scope, &decoded)
        });
        if let Some(key) = &receipt_key {
            if let Some(receipt) = lookup_receipt_by_digest(&self.runtime, key, unix_time_ms())? {
                let bookmark = std::str::from_utf8(&receipt.body)
                    .ok()
                    .and_then(|body| crate::replication::CausalBookmark::decode(body).ok())
                    .ok_or_else(|| RedDBError::Internal("invalid metrics receipt".into()))?;
                let lsn = bookmark.commit_lsn();
                if bookmark.term() != self.runtime.current_replication_term() {
                    return Err(RedDBError::CommitUncertain {
                        lsn,
                        detail: "metrics receipt belongs to a previous replication term".into(),
                    });
                }
                self.runtime.recover_transactional_replication()?;
                materialize_metrics_rollups(&self.runtime, &collection, &contract)?;
                drop(publication);
                self.runtime.enforce_commit_policy_for_policy(lsn, policy)?;
                return Ok(());
            }
        }

        let batch = self
            .runtime
            .decode_remote_write(&collection, &scope, &decoded)?;
        let mut commit_lsn = 0;
        if !batch.entities.is_empty() {
            if let (Some(lsn), Some(key)) = (replication_lsn, receipt_key) {
                let expires_at_ms =
                    contract
                        .metrics_raw_retention_ms
                        .map_or(u64::MAX, |retention| {
                            batch
                                .entities
                                .iter()
                                .filter_map(|entity| match &entity.data {
                                    EntityData::TimeSeries(point) => {
                                        Some(point.timestamp_ns / 1_000_000)
                                    }
                                    _ => None,
                                })
                                .max()
                                .unwrap_or(0)
                                .max(unix_time_ms())
                                .saturating_add(retention)
                        });
                let transaction = BatchTransaction::begin(&self.runtime)?;
                self.runtime.with_deferred_store_wal_if_transaction(|| {
                    self.runtime
                        .insert_metrics_samples(&collection, batch.entities)?;
                    let receipt = crate::replication::CausalBookmark::new(
                        self.runtime.current_replication_term(),
                        lsn,
                    )
                    .encode();
                    let id = insert_receipt_by_digest(
                        &self.runtime,
                        &collection,
                        key,
                        204,
                        receipt.as_bytes(),
                        expires_at_ms,
                    )?;
                    self.runtime.cdc_emit_no_cache_invalidate(
                        ChangeOperation::Insert,
                        RECEIPT_COLLECTION,
                        id.raw(),
                        "entity",
                    )?;
                    Ok(())
                })?;
                let result = transaction.commit()?;
                let actual_lsn = result
                    .bookmark
                    .as_deref()
                    .and_then(|bookmark| crate::replication::CausalBookmark::decode(bookmark).ok())
                    .map(|bookmark| bookmark.commit_lsn());
                if actual_lsn != Some(lsn) {
                    return Err(RedDBError::Internal(
                        "metrics commit did not publish its receipt position".into(),
                    ));
                }
                commit_lsn = lsn;
            } else {
                self.runtime
                    .insert_metrics_samples(&collection, batch.entities)?;
            }
            materialize_metrics_rollups(&self.runtime, &collection, &contract)?;
        }
        batch.stats.record(&self.runtime);
        drop(publication);
        self.runtime
            .enforce_commit_policy_for_policy(commit_lsn, policy)?;
        Ok(())
    }

    fn prometheus_instant_vector(
        &self,
        selector: PromSelector,
        eval_time_ns: Option<u64>,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<Vec<PromVectorSample>> {
        let mut latest_by_series: BTreeMap<Vec<(String, String)>, PromVectorSample> =
            BTreeMap::new();
        for contract in self
            .runtime
            .db()
            .collection_contracts()
            .into_iter()
            .filter(|contract| {
                contract.declared_model == CollectionModel::METRICS
                    && scope.allows_collection(&contract.name)
            })
        {
            for_each_visible_metrics_point(
                &self.runtime,
                &contract.name,
                eval_time_ns.map(|end| (0, end)),
                |point| {
                    if point.metric != selector.metric
                        || eval_time_ns.is_some_and(|time| point.timestamp_ns > time)
                        || !point_in_metrics_scope(point, scope)
                    {
                        return;
                    }
                    let labels = prometheus_labels_for_point(point);
                    if !selector_matches(&selector, &labels) {
                        return;
                    }
                    let series_key = labels
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone()))
                        .collect::<Vec<_>>();
                    let candidate = PromVectorSample {
                        labels,
                        timestamp_ns: point.timestamp_ns,
                        value: point.value,
                    };
                    match latest_by_series.get(&series_key) {
                        Some(existing) if existing.timestamp_ns >= candidate.timestamp_ns => {}
                        _ => {
                            latest_by_series.insert(series_key, candidate);
                        }
                    }
                },
            )?;
        }

        Ok(latest_by_series
            .into_values()
            .filter(|sample| !is_prometheus_stale_marker(sample.value))
            .collect())
    }

    fn prometheus_range_matrix(
        &self,
        selector: PromSelector,
        range: PromQueryRange,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<Vec<PromRangeSeries>> {
        let mut samples_by_series: BTreeMap<Vec<(String, String)>, PromRangeSeries> =
            BTreeMap::new();
        let store = self.runtime.db().store();
        for contract in self
            .runtime
            .db()
            .collection_contracts()
            .into_iter()
            .filter(|contract| {
                contract.declared_model == CollectionModel::METRICS
                    && scope.allows_collection(&contract.name)
            })
        {
            let sources = if self.runtime.vcs_is_versioned(&contract.name)? {
                vec![MetricsRangeSource {
                    collection: contract.name.clone(),
                    min_inclusive_ns: None,
                    max_exclusive_ns: None,
                }]
            } else {
                metrics_range_sources(store.as_ref(), &contract, range)
            };
            for source in sources {
                for_each_visible_metrics_point(
                    &self.runtime,
                    &source.collection,
                    Some((range.start_ns, range.end_ns)),
                    |point| {
                        if !source.contains(point.timestamp_ns) {
                            return;
                        }
                        if point.metric != selector.metric {
                            return;
                        }
                        if point.timestamp_ns < range.start_ns || point.timestamp_ns > range.end_ns
                        {
                            return;
                        }
                        if !point_in_metrics_scope(point, scope) {
                            return;
                        }
                        let labels = prometheus_labels_for_point(point);
                        if !selector_matches(&selector, &labels) {
                            return;
                        }
                        let series_key = labels
                            .iter()
                            .map(|(name, value)| (name.clone(), value.clone()))
                            .collect::<Vec<_>>();
                        samples_by_series
                            .entry(series_key)
                            .or_insert_with(|| PromRangeSeries {
                                labels,
                                values: Vec::new(),
                            })
                            .values
                            .push(PromRangeValue {
                                timestamp_ns: point.timestamp_ns,
                                value: point.value,
                            });
                    },
                )?;
            }
        }

        let mut matrix = Vec::new();
        for mut series in samples_by_series.into_values() {
            series.values.sort_by_key(|sample| sample.timestamp_ns);
            series.values = align_range_values_to_steps(&series.values, range);
            if !series.values.is_empty() {
                matrix.push(series);
            }
        }
        Ok(matrix)
    }

    fn prometheus_eval_instant(
        &self,
        expression: PromExpression,
        eval_time_ns: Option<u64>,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<PromInstantEval> {
        match expression {
            PromExpression::Scalar(value) => Ok(PromInstantEval::Scalar(value)),
            PromExpression::Selector(selector) => self
                .prometheus_instant_vector(selector, eval_time_ns, scope)
                .map(PromInstantEval::Vector),
            PromExpression::RangeFunction {
                function,
                selector,
                window_ns,
            } => self
                .prometheus_range_function_vector(
                    function,
                    selector,
                    window_ns,
                    eval_time_ns,
                    scope,
                )
                .map(PromInstantEval::Vector),
            PromExpression::Aggregate {
                op,
                grouping,
                expression,
            } => match self.prometheus_eval_instant(*expression, eval_time_ns, scope)? {
                PromInstantEval::Vector(samples) => Ok(PromInstantEval::Vector(aggregate_vector(
                    samples, op, grouping,
                ))),
                PromInstantEval::Scalar(_) => Err(RedDBError::Query(
                    "unsupported PromQL aggregation over scalar".to_string(),
                )),
            },
            PromExpression::HistogramQuantile {
                quantile,
                expression,
            } => match self.prometheus_eval_instant(*expression, eval_time_ns, scope)? {
                PromInstantEval::Vector(samples) => Ok(PromInstantEval::Vector(
                    histogram_quantile_vector(quantile, samples),
                )),
                PromInstantEval::Scalar(_) => Err(RedDBError::Query(
                    "unsupported histogram_quantile over scalar".to_string(),
                )),
            },
            PromExpression::Arithmetic { op, left, right } => {
                let left = self.prometheus_eval_instant(*left, eval_time_ns, scope)?;
                let right = self.prometheus_eval_instant(*right, eval_time_ns, scope)?;
                apply_instant_arithmetic(left, right, op)
            }
        }
    }

    fn prometheus_eval_range(
        &self,
        expression: PromExpression,
        range: PromQueryRange,
        scope: &MetricsRequestScope,
        window_work_left: &mut usize,
    ) -> RedDBResult<PromRangeEval> {
        match expression {
            PromExpression::Scalar(value) => Ok(PromRangeEval::Scalar(value)),
            PromExpression::Selector(selector) => self
                .prometheus_range_matrix(selector, range, scope)
                .map(PromRangeEval::Matrix),
            PromExpression::RangeFunction {
                function,
                selector,
                window_ns,
            } => self
                .prometheus_range_function_matrix(
                    function,
                    selector,
                    window_ns,
                    range,
                    scope,
                    window_work_left,
                )
                .map(PromRangeEval::Matrix),
            PromExpression::Aggregate {
                op,
                grouping,
                expression,
            } => match self.prometheus_eval_range(*expression, range, scope, window_work_left)? {
                PromRangeEval::Matrix(series) => Ok(PromRangeEval::Matrix(aggregate_matrix(
                    series, op, grouping,
                ))),
                PromRangeEval::Scalar(_) => Err(RedDBError::Query(
                    "unsupported PromQL aggregation over scalar".to_string(),
                )),
            },
            PromExpression::HistogramQuantile {
                quantile,
                expression,
            } => match self.prometheus_eval_range(*expression, range, scope, window_work_left)? {
                PromRangeEval::Matrix(series) => Ok(PromRangeEval::Matrix(
                    histogram_quantile_matrix(quantile, series),
                )),
                PromRangeEval::Scalar(_) => Err(RedDBError::Query(
                    "unsupported histogram_quantile over scalar".to_string(),
                )),
            },
            PromExpression::Arithmetic { op, left, right } => {
                let left = self.prometheus_eval_range(*left, range, scope, window_work_left)?;
                let right = self.prometheus_eval_range(*right, range, scope, window_work_left)?;
                apply_range_arithmetic(left, right, op)
            }
        }
    }

    fn prometheus_range_function_vector(
        &self,
        function: PromRangeFunction,
        selector: PromSelector,
        window_ns: u64,
        eval_time_ns: Option<u64>,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<Vec<PromVectorSample>> {
        let eval_time_ns = match eval_time_ns {
            Some(time) => time,
            None => match self.latest_timestamp_for_selector(&selector, scope)? {
                Some(time) => time,
                None => return Ok(Vec::new()),
            },
        };
        let window_start_ns = eval_time_ns.saturating_sub(window_ns);
        let samples_by_series =
            self.prometheus_samples_by_series(&selector, window_start_ns, eval_time_ns, scope)?;
        let mut vector = Vec::new();
        for mut series in samples_by_series.into_values() {
            function.prepare_series(&mut series);
            let window = function.window(&series.values, window_ns, eval_time_ns);
            if let Some(value) = function.evaluate(window) {
                vector.push(PromVectorSample {
                    labels: series.labels,
                    timestamp_ns: eval_time_ns,
                    value,
                });
            }
        }
        Ok(vector)
    }

    fn prometheus_range_function_matrix(
        &self,
        function: PromRangeFunction,
        selector: PromSelector,
        window_ns: u64,
        range: PromQueryRange,
        scope: &MetricsRequestScope,
        window_work_left: &mut usize,
    ) -> RedDBResult<Vec<PromRangeSeries>> {
        let fetch_start_ns = range.start_ns.saturating_sub(window_ns);
        let samples_by_series =
            self.prometheus_samples_by_series(&selector, fetch_start_ns, range.end_ns, scope)?;
        let mut matrix = Vec::new();
        for mut series in samples_by_series.into_values() {
            function.prepare_series(&mut series);
            let mut values = Vec::new();
            let mut step = range.start_ns;
            while step <= range.end_ns {
                let window = function.window(&series.values, window_ns, step);
                function.charge_window(window.len(), window_work_left)?;
                if let Some(value) = function.evaluate(window) {
                    values.push(PromRangeValue {
                        timestamp_ns: step,
                        value,
                    });
                }
                match step.checked_add(range.step_ns) {
                    Some(next) if next > step => step = next,
                    _ => break,
                }
            }
            if !values.is_empty() {
                series.values = values;
                matrix.push(series);
            }
        }
        Ok(matrix)
    }

    fn latest_timestamp_for_selector(
        &self,
        selector: &PromSelector,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<Option<u64>> {
        let mut latest = None;
        for series in self
            .prometheus_samples_by_series(selector, 0, u64::MAX, scope)?
            .into_values()
        {
            for sample in series.values {
                if latest.is_none_or(|current| sample.timestamp_ns > current) {
                    latest = Some(sample.timestamp_ns);
                }
            }
        }
        Ok(latest)
    }

    fn prometheus_samples_by_series(
        &self,
        selector: &PromSelector,
        start_ns: u64,
        end_ns: u64,
        scope: &MetricsRequestScope,
    ) -> RedDBResult<BTreeMap<Vec<(String, String)>, PromRangeSeries>> {
        let mut samples_by_series: BTreeMap<Vec<(String, String)>, PromRangeSeries> =
            BTreeMap::new();
        for contract in self
            .runtime
            .db()
            .collection_contracts()
            .into_iter()
            .filter(|contract| {
                contract.declared_model == CollectionModel::METRICS
                    && scope.allows_collection(&contract.name)
            })
        {
            for_each_visible_metrics_point(
                &self.runtime,
                &contract.name,
                Some((start_ns, end_ns)),
                |point| {
                    if point.metric != selector.metric {
                        return;
                    }
                    if point.timestamp_ns < start_ns || point.timestamp_ns > end_ns {
                        return;
                    }
                    if !point_in_metrics_scope(point, scope) {
                        return;
                    }
                    let labels = prometheus_labels_for_point(point);
                    if !selector_matches(selector, &labels) {
                        return;
                    }
                    let series_key = labels
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone()))
                        .collect::<Vec<_>>();
                    samples_by_series
                        .entry(series_key)
                        .or_insert_with(|| PromRangeSeries {
                            labels,
                            values: Vec::new(),
                        })
                        .values
                        .push(PromRangeValue {
                            timestamp_ns: point.timestamp_ns,
                            value: point.value,
                        });
                },
            )?;
        }
        Ok(samples_by_series)
    }
}

fn prometheus_receipt_key(
    collection: &str,
    collection_created_at_ms: u128,
    scope: &MetricsRequestScope,
    payload: &[u8],
) -> String {
    let mut material = b"prometheus_remote_write".to_vec();
    material.extend_from_slice(&collection_created_at_ms.to_be_bytes());
    for part in [collection, scope.tenant.as_str(), scope.namespace.as_str()] {
        material.extend_from_slice(&(part.len() as u64).to_be_bytes());
        material.extend_from_slice(part.as_bytes());
    }
    material.extend_from_slice(&crate::crypto::sha256(payload));
    hex::encode(crate::crypto::sha256(&material))
}

struct PromLabelQuery {
    start: u64,
    end: u64,
    limit: usize,
    selectors: Vec<PromSelector>,
}

impl PromLabelQuery {
    fn parse(query: &BTreeMap<String, String>) -> Result<Self, String> {
        let mut params = Self {
            start: 0,
            end: u64::MAX,
            limit: 0,
            selectors: Vec::new(),
        };
        let timestamp = |raw: &str| match raw.parse::<jiff::Timestamp>() {
            Ok(ts) => {
                u64::try_from(ts.as_nanosecond()).map_err(|_| "timestamp out of range".to_string())
            }
            Err(_) => parse_prom_timestamp_ns(raw),
        };
        let mut add = |key: &str, value: &str| -> Result<(), String> {
            let value = percent_decode(value)?;
            match percent_decode(key)?.as_str() {
                "start" => params.start = timestamp(&value)?,
                "end" => params.end = timestamp(&value)?,
                "limit" => {
                    params.limit = value
                        .parse()
                        .map_err(|_| "invalid label limit".to_string())?
                }
                "match[]" => {
                    let text = value.trim();
                    let selector = if let Some(inner) =
                        text.strip_prefix('{').and_then(|s| s.strip_suffix('}'))
                    {
                        let matchers = parse_prom_label_matchers(inner)?;
                        if !matchers.iter().any(|m| match m.op {
                            PromLabelMatcherOp::Equal => !m.value.is_empty(),
                            PromLabelMatcherOp::NotEqual => m.value.is_empty(),
                        }) {
                            return Err("match[] must exclude empty label sets".to_string());
                        }
                        PromSelector {
                            metric: String::new(),
                            matchers,
                        }
                    } else {
                        parse_prom_selector(text)?
                    };
                    params.selectors.push(selector);
                }
                _ => {}
            }
            Ok(())
        };
        if let Some(raw) = query.get("") {
            for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                add(key, value)?;
            }
        } else {
            for (key, value) in query {
                add(key, value)?;
            }
        }
        if params.start > params.end {
            return Err("start must be at or before end".to_string());
        }
        Ok(params)
    }
}

fn prometheus_query_param(
    query: &BTreeMap<String, String>,
    body: Option<&[u8]>,
) -> Result<String, String> {
    prometheus_required_param(query, body, "query")
}

fn prometheus_required_param(
    query: &BTreeMap<String, String>,
    body: Option<&[u8]>,
    name: &str,
) -> Result<String, String> {
    if let Some(value) = query.get("query") {
        if name == "query" {
            return percent_decode(value).map_err(|err| format!("invalid {name} parameter: {err}"));
        }
    }
    if let Some(value) = query.get(name) {
        return percent_decode(value).map_err(|err| format!("invalid {name} parameter: {err}"));
    }
    if let Some(body) = body {
        let body = std::str::from_utf8(body)
            .map_err(|err| format!("invalid form body encoding: {err}"))?;
        for pair in body.split('&') {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            if key == name {
                return percent_decode(value)
                    .map_err(|err| format!("invalid {name} form field: {err}"));
            }
        }
    }
    Err(format!("missing required query parameter '{name}'"))
}

fn prometheus_optional_param(
    query: &BTreeMap<String, String>,
    body: Option<&[u8]>,
    name: &str,
) -> Result<Option<String>, String> {
    match prometheus_required_param(query, body, name) {
        Ok(value) => Ok(Some(value)),
        Err(err) if err == format!("missing required query parameter '{name}'") => Ok(None),
        Err(err) => Err(err),
    }
}

fn parse_prom_query_range(
    query: &BTreeMap<String, String>,
    body: Option<&[u8]>,
) -> Result<PromQueryRange, String> {
    let start_ns = parse_prom_timestamp_ns(&prometheus_required_param(query, body, "start")?)?;
    let end_ns = parse_prom_timestamp_ns(&prometheus_required_param(query, body, "end")?)?;
    let step_ns = parse_prom_step_ns(&prometheus_required_param(query, body, "step")?)?;
    if end_ns < start_ns {
        return Err("invalid query_range: end must be greater than or equal to start".to_string());
    }
    if step_ns == 0 {
        return Err("invalid query_range: step must be positive".to_string());
    }
    if (end_ns - start_ns) / step_ns >= 11_000 {
        return Err("invalid query_range: too many points; increase step".to_string());
    }
    Ok(PromQueryRange {
        start_ns,
        end_ns,
        step_ns,
    })
}

fn parse_prom_timestamp_ns(input: &str) -> Result<u64, String> {
    let invalid = || format!("invalid query_range timestamp '{input}'");
    let unsigned = input.strip_prefix(['+', '-']).unwrap_or(input);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<isize>().map_err(|_| invalid())?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let mut digits = whole.bytes().chain(fraction.bytes());
    if (whole.is_empty() && fraction.is_empty()) || !digits.clone().all(|d| d.is_ascii_digit()) {
        return Err(invalid());
    }
    if digits.clone().all(|d| d == b'0') {
        return Ok(0);
    }
    if input.starts_with('-') {
        return Err(invalid());
    }

    let Some(nanosecond_digits) = (whole.len() + 9).checked_add_signed(exponent) else {
        return Ok(0);
    };
    let mut nanos = 0_u64;
    for _ in 0..nanosecond_digits {
        let digit = digits.next().unwrap_or(b'0') - b'0';
        nanos = nanos
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(digit)))
            .ok_or_else(invalid)?;
    }
    if digits.next().is_some_and(|digit| digit >= b'5') {
        nanos = nanos.checked_add(1).ok_or_else(invalid)?;
    }
    Ok(nanos)
}

fn parse_prom_step_ns(input: &str) -> Result<u64, String> {
    if let Ok(seconds) = input.parse::<f64>() {
        if seconds.is_finite() && seconds > 0.0 {
            return Ok((seconds * 1_000_000_000.0).round() as u64);
        }
        return Err("invalid query_range step: step must be positive".to_string());
    }

    let split = input
        .find(|ch: char| !ch.is_ascii_digit() && ch != '.')
        .ok_or_else(|| format!("invalid query_range step '{input}'"))?;
    let amount = input[..split]
        .parse::<f64>()
        .map_err(|_| format!("invalid query_range step '{input}'"))?;
    if !amount.is_finite() || amount <= 0.0 {
        return Err("invalid query_range step: step must be positive".to_string());
    }
    let unit = &input[split..];
    let seconds = match unit {
        "ms" => amount / 1_000.0,
        "s" => amount,
        "m" => amount * 60.0,
        "h" => amount * 3_600.0,
        "d" => amount * 86_400.0,
        _ => return Err(format!("invalid query_range step unit '{unit}'")),
    };
    Ok((seconds * 1_000_000_000.0).round() as u64)
}

fn parse_prom_expression(input: &str) -> Result<PromExpression, String> {
    use PromRangeFunction::OverTime;

    let input = input.trim();
    if let Some((left, op, right)) = split_top_level_arithmetic(input, &['+', '-']) {
        return Ok(PromExpression::Arithmetic {
            op,
            left: Box::new(parse_prom_expression(left)?),
            right: Box::new(parse_prom_expression(right)?),
        });
    }
    if let Some((left, op, right)) = split_top_level_arithmetic(input, &['*', '/']) {
        return Ok(PromExpression::Arithmetic {
            op,
            left: Box::new(parse_prom_expression(left)?),
            right: Box::new(parse_prom_expression(right)?),
        });
    }
    if let Ok(value) = input.parse::<f64>() {
        if value.is_finite() {
            return Ok(PromExpression::Scalar(value));
        }
    }
    if let Some(inner) = input
        .strip_prefix("histogram_quantile(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        let (quantile_text, expression_text) = split_histogram_quantile_args(inner)?;
        let quantile = quantile_text
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("invalid histogram_quantile quantile '{quantile_text}'"))?;
        if !quantile.is_finite() || !(0.0..=1.0).contains(&quantile) {
            return Err("invalid histogram_quantile quantile: expected 0 <= q <= 1".to_string());
        }
        return Ok(PromExpression::HistogramQuantile {
            quantile,
            expression: Box::new(parse_prom_expression(expression_text)?),
        });
    }
    if let Some(aggregate) = parse_prom_aggregate(input)? {
        return Ok(aggregate);
    }
    for (name, function) in [
        ("rate", PromRangeFunction::Rate),
        ("irate", PromRangeFunction::IRate),
        ("increase", PromRangeFunction::Increase),
        ("avg_over_time", OverTime(PromAggregateOp::Avg)),
        ("min_over_time", OverTime(PromAggregateOp::Min)),
        ("max_over_time", OverTime(PromAggregateOp::Max)),
        ("count_over_time", OverTime(PromAggregateOp::Count)),
        ("sum_over_time", OverTime(PromAggregateOp::Sum)),
    ] {
        if let Some(inner) = input
            .strip_prefix(name)
            .and_then(|rest| rest.trim_start().strip_prefix('('))
            .and_then(|rest| rest.strip_suffix(')'))
        {
            let (selector_text, window_text) = parse_range_vector_inner(inner.trim())?;
            let selector = parse_prom_selector(selector_text)?;
            let window_ns = parse_prom_duration_ns(window_text)?;
            return Ok(PromExpression::RangeFunction {
                function,
                selector,
                window_ns,
            });
        }
    }

    if input.contains('(') || input.contains(')') || input.contains('[') || input.contains(']') {
        return Err(format!(
            "unsupported PromQL '{input}': expected a selector or a supported function of selector[window]"
        ));
    }
    parse_prom_selector(input).map(PromExpression::Selector)
}

fn split_histogram_quantile_args(input: &str) -> Result<(&str, &str), String> {
    let mut paren_depth = 0_i32;
    let mut bracket_depth = 0_i32;
    let mut brace_depth = 0_i32;
    let mut in_string = false;
    let mut escaped = false;
    for (idx, ch) in input.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '(' => paren_depth += 1,
            ')' => paren_depth -= 1,
            '[' => bracket_depth += 1,
            ']' => bracket_depth -= 1,
            '{' => brace_depth += 1,
            '}' => brace_depth -= 1,
            ',' if paren_depth == 0 && bracket_depth == 0 && brace_depth == 0 => {
                let left = input[..idx].trim();
                let right = input[idx + ch.len_utf8()..].trim();
                if left.is_empty() || right.is_empty() {
                    break;
                }
                return Ok((left, right));
            }
            _ => {}
        }
    }
    Err("unsupported histogram_quantile shape: expected histogram_quantile(q, expr)".to_string())
}

fn split_top_level_arithmetic<'a>(
    input: &'a str,
    ops: &[char],
) -> Option<(&'a str, PromArithmeticOp, &'a str)> {
    let mut paren_depth = 0_i32;
    let mut bracket_depth = 0_i32;
    let mut brace_depth = 0_i32;
    let mut in_string = false;
    let mut escaped = false;
    let chars = input.char_indices().collect::<Vec<_>>();
    for (idx, ch) in chars.into_iter().rev() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            ')' => paren_depth += 1,
            '(' => paren_depth -= 1,
            ']' => bracket_depth += 1,
            '[' => bracket_depth -= 1,
            '}' => brace_depth += 1,
            '{' => brace_depth -= 1,
            op if paren_depth == 0
                && bracket_depth == 0
                && brace_depth == 0
                && ops.contains(&op) =>
            {
                if idx == 0 {
                    continue;
                }
                let left = input[..idx].trim();
                let right = input[idx + ch.len_utf8()..].trim();
                if left.is_empty() || right.is_empty() {
                    continue;
                }
                let op = match op {
                    '+' => PromArithmeticOp::Add,
                    '-' => PromArithmeticOp::Sub,
                    '*' => PromArithmeticOp::Mul,
                    '/' => PromArithmeticOp::Div,
                    _ => return None,
                };
                return Some((left, op, right));
            }
            _ => {}
        }
    }
    None
}

fn parse_prom_aggregate(input: &str) -> Result<Option<PromExpression>, String> {
    for (name, op) in [
        ("sum", PromAggregateOp::Sum),
        ("avg", PromAggregateOp::Avg),
        ("min", PromAggregateOp::Min),
        ("max", PromAggregateOp::Max),
        ("count", PromAggregateOp::Count),
    ] {
        let Some(rest) = input.strip_prefix(name) else {
            continue;
        };
        let rest = rest.trim_start();
        if rest.starts_with('(') {
            let (inner, after) = parse_parenthesized(rest)?;
            if !after.trim().is_empty() {
                return Err(format!("unsupported PromQL aggregate '{input}'"));
            }
            return Ok(Some(PromExpression::Aggregate {
                op,
                grouping: PromGrouping::None,
                expression: Box::new(parse_prom_expression(inner)?),
            }));
        }

        let (grouping, rest) = if let Some(after) = rest.strip_prefix("by") {
            let (labels, after) = parse_grouping_labels(after.trim_start())?;
            (PromGrouping::By(labels), after)
        } else if let Some(after) = rest.strip_prefix("without") {
            let (labels, after) = parse_grouping_labels(after.trim_start())?;
            (PromGrouping::Without(labels), after)
        } else {
            continue;
        };
        let (inner, after) = parse_parenthesized(rest.trim_start())?;
        if !after.trim().is_empty() {
            return Err(format!("unsupported PromQL aggregate '{input}'"));
        }
        return Ok(Some(PromExpression::Aggregate {
            op,
            grouping,
            expression: Box::new(parse_prom_expression(inner)?),
        }));
    }
    Ok(None)
}

fn parse_grouping_labels(input: &str) -> Result<(Vec<String>, &str), String> {
    let (inner, after) = parse_parenthesized(input)?;
    let mut labels = Vec::new();
    for raw in inner.split(',') {
        let label = raw.trim();
        if label.is_empty() {
            continue;
        }
        if !valid_label_name(label) {
            return Err(format!("unsupported PromQL grouping label '{label}'"));
        }
        labels.push(label.to_string());
    }
    Ok((labels, after))
}

fn parse_parenthesized(input: &str) -> Result<(&str, &str), String> {
    if !input.starts_with('(') {
        return Err("unsupported PromQL: expected parenthesized expression".to_string());
    }
    let mut depth = 0_i32;
    let mut in_string = false;
    let mut escaped = false;
    for (idx, ch) in input.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Ok((&input[1..idx], &input[idx + ch.len_utf8()..]));
                }
            }
            _ => {}
        }
    }
    Err("unsupported PromQL: unbalanced parentheses".to_string())
}

fn parse_range_vector_inner(input: &str) -> Result<(&str, &str), String> {
    let close = input
        .rfind(']')
        .ok_or_else(|| "unsupported function shape: missing range window".to_string())?;
    if close != input.len() - 1 {
        return Err("unsupported function shape: range window must end the argument".to_string());
    }
    let open = input[..close]
        .rfind('[')
        .ok_or_else(|| "unsupported function shape: missing range window".to_string())?;
    let selector = input[..open].trim();
    let window = input[open + 1..close].trim();
    if selector.is_empty() || window.is_empty() {
        return Err("unsupported function shape: selector and window are required".to_string());
    }
    Ok((selector, window))
}

fn parse_prom_duration_ns(input: &str) -> Result<u64, String> {
    let split = input
        .find(|ch: char| !ch.is_ascii_digit() && ch != '.')
        .ok_or_else(|| format!("invalid PromQL duration '{input}'"))?;
    let amount = input[..split]
        .parse::<f64>()
        .map_err(|_| format!("invalid PromQL duration '{input}'"))?;
    if !amount.is_finite() || amount <= 0.0 {
        return Err("invalid PromQL duration: duration must be positive".to_string());
    }
    let unit = &input[split..];
    let seconds = match unit {
        "ms" => amount / 1_000.0,
        "s" => amount,
        "m" => amount * 60.0,
        "h" => amount * 3_600.0,
        "d" => amount * 86_400.0,
        _ => return Err(format!("invalid PromQL duration unit '{unit}'")),
    };
    Ok((seconds * 1_000_000_000.0).round() as u64)
}

fn parse_prom_selector(input: &str) -> Result<PromSelector, String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("unsupported PromQL: empty query".to_string());
    }
    if input.contains('(') || input.contains(')') || input.contains('[') || input.contains(']') {
        return Err(format!(
            "unsupported PromQL '{input}': only instant metric selectors are supported"
        ));
    }

    let (metric, matcher_text) = match input.find('{') {
        Some(open) => {
            if !input.ends_with('}') {
                return Err(format!(
                    "unsupported PromQL '{input}': selector braces are not balanced"
                ));
            }
            (&input[..open], Some(&input[open + 1..input.len() - 1]))
        }
        None => (input, None),
    };
    let metric = metric.trim();
    if !valid_metric_name(metric) {
        return Err(format!("unsupported PromQL '{input}': invalid metric name"));
    }
    let matchers = match matcher_text {
        Some(text) => parse_prom_label_matchers(text)?,
        None => Vec::new(),
    };
    Ok(PromSelector {
        metric: metric.to_string(),
        matchers,
    })
}

fn parse_prom_label_matchers(input: &str) -> Result<Vec<PromLabelMatcher>, String> {
    let mut matchers = Vec::new();
    let mut rest = input.trim();
    while !rest.is_empty() {
        let name_len = rest
            .char_indices()
            .take_while(|(_, ch)| *ch == '_' || ch.is_ascii_alphanumeric())
            .map(|(idx, ch)| idx + ch.len_utf8())
            .last()
            .unwrap_or(0);
        if name_len == 0 {
            return Err(format!("unsupported PromQL matcher near '{rest}'"));
        }
        let name = &rest[..name_len];
        if !valid_label_name(name) {
            return Err(format!(
                "unsupported PromQL matcher: invalid label name '{name}'"
            ));
        }
        rest = rest[name_len..].trim_start();

        let (op, after_op) = if rest.starts_with("=~") || rest.starts_with("!~") {
            return Err("unsupported PromQL matcher: regex matchers are not supported".to_string());
        } else if let Some(after) = rest.strip_prefix("!=") {
            (PromLabelMatcherOp::NotEqual, after)
        } else if let Some(after) = rest.strip_prefix('=') {
            (PromLabelMatcherOp::Equal, after)
        } else {
            return Err(format!(
                "unsupported PromQL matcher for label '{name}': expected = or !="
            ));
        };
        rest = after_op.trim_start();
        let (value, after_value) = parse_quoted_matcher_value(rest)?;
        rest = after_value.trim_start();
        matchers.push(PromLabelMatcher {
            name: name.to_string(),
            op,
            value,
        });

        if let Some(after_comma) = rest.strip_prefix(',') {
            rest = after_comma.trim_start();
            if rest.is_empty() {
                return Err("unsupported PromQL matcher: trailing comma".to_string());
            }
        } else if !rest.is_empty() {
            return Err(format!("unsupported PromQL matcher near '{rest}'"));
        }
    }
    Ok(matchers)
}

fn parse_quoted_matcher_value(input: &str) -> Result<(String, &str), String> {
    let mut chars = input.char_indices();
    match chars.next() {
        Some((_, '"')) => {}
        _ => return Err("unsupported PromQL matcher: value must be quoted".to_string()),
    }

    let mut value = String::new();
    let mut escaped = false;
    for (idx, ch) in chars {
        if escaped {
            value.push(ch);
            escaped = false;
            continue;
        }
        match ch {
            '\\' => escaped = true,
            '"' => return Ok((value, &input[idx + ch.len_utf8()..])),
            other => value.push(other),
        }
    }
    Err("unsupported PromQL matcher: unterminated quoted value".to_string())
}

fn selector_matches(selector: &PromSelector, labels: &BTreeMap<String, String>) -> bool {
    selector.matchers.iter().all(|matcher| {
        let value = labels.get(&matcher.name).map_or("", String::as_str);
        match matcher.op {
            PromLabelMatcherOp::Equal => value == matcher.value.as_str(),
            PromLabelMatcherOp::NotEqual => value != matcher.value.as_str(),
        }
    })
}

fn point_in_metrics_scope(
    point: &crate::storage::TimeSeriesData,
    scope: &MetricsRequestScope,
) -> bool {
    point
        .tags
        .get("__tenant_id")
        .is_some_and(|tenant| tenant == &scope.tenant)
        && point
            .tags
            .get("__namespace")
            .is_some_and(|namespace| namespace == &scope.namespace)
}

fn prometheus_labels_for_point(point: &crate::storage::TimeSeriesData) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    labels.insert("__name__".to_string(), point.metric.clone());
    for (name, value) in &point.tags {
        if matches!(
            name.as_str(),
            "__tenant_id" | "__namespace" | "__reddb_kind"
        ) {
            continue;
        }
        labels.insert(name.clone(), value.clone());
    }
    labels
}

fn prometheus_timestamp_json(timestamp_ns: u64) -> JsonValue {
    let seconds = timestamp_ns / 1_000_000_000;
    let nanos = timestamp_ns % 1_000_000_000;
    let mut text = seconds.to_string();
    if nanos != 0 {
        use std::fmt::Write;
        write!(&mut text, ".{nanos:09}").expect("write timestamp to string");
        while text.ends_with('0') {
            text.pop();
        }
    }
    JsonValue::Decimal(text)
}

fn prometheus_vector_response(samples: Vec<PromVectorSample>) -> HttpResponse {
    let result = samples
        .into_iter()
        .map(|sample| {
            let mut object = Map::new();
            object.insert("metric".to_string(), string_map_json(sample.labels));
            object.insert(
                "value".to_string(),
                JsonValue::Array(vec![
                    prometheus_timestamp_json(sample.timestamp_ns),
                    JsonValue::String(format_prometheus_value(sample.value)),
                ]),
            );
            JsonValue::Object(object)
        })
        .collect::<Vec<_>>();

    let mut data = Map::new();
    data.insert(
        "resultType".to_string(),
        JsonValue::String("vector".to_string()),
    );
    data.insert("result".to_string(), JsonValue::Array(result));

    let mut root = Map::new();
    root.insert(
        "status".to_string(),
        JsonValue::String("success".to_string()),
    );
    root.insert("data".to_string(), JsonValue::Object(data));
    json_response(200, JsonValue::Object(root))
}

fn align_range_values_to_steps(
    samples: &[PromRangeValue],
    range: PromQueryRange,
) -> Vec<PromRangeValue> {
    let mut aligned = Vec::new();
    let mut sample_index = 0;
    let mut latest = None;
    let mut step = range.start_ns;
    while step <= range.end_ns {
        while sample_index < samples.len() && samples[sample_index].timestamp_ns <= step {
            latest = Some(samples[sample_index]);
            sample_index += 1;
        }
        if let Some(sample) = latest.filter(|sample| !is_prometheus_stale_marker(sample.value)) {
            aligned.push(PromRangeValue {
                timestamp_ns: step,
                value: sample.value,
            });
        }
        match step.checked_add(range.step_ns) {
            Some(next) if next > step => step = next,
            _ => break,
        }
    }
    aligned
}

impl PromRangeFunction {
    fn prepare_series(self, series: &mut PromRangeSeries) {
        if matches!(self, Self::OverTime(_)) {
            series.labels.remove("__name__");
        }
        series
            .values
            .retain(|sample| !is_prometheus_stale_marker(sample.value));
        series.values.sort_by_key(|sample| sample.timestamp_ns);
    }

    fn window(
        self,
        samples: &[PromRangeValue],
        window_ns: u64,
        eval_time_ns: u64,
    ) -> &[PromRangeValue] {
        let end = samples.partition_point(|sample| sample.timestamp_ns <= eval_time_ns);
        let start = samples[..end].partition_point(|sample| {
            let age_ns = eval_time_ns - sample.timestamp_ns;
            match self {
                Self::OverTime(_) => age_ns >= window_ns,
                _ => age_ns > window_ns,
            }
        });
        &samples[start..end]
    }

    fn charge_window(self, samples: usize, remaining: &mut usize) -> RedDBResult<()> {
        let work = match self {
            Self::OverTime(PromAggregateOp::Count) => 1,
            Self::IRate => samples.min(2),
            _ => samples,
        };
        *remaining = remaining.checked_sub(work.max(1)).ok_or_else(|| {
            RedDBError::Query("query_range exceeds the window work limit, increase step or narrow the selected series".into())
        })?;
        Ok(())
    }

    fn evaluate(self, window: &[PromRangeValue]) -> Option<f64> {
        match self {
            Self::OverTime(op) => aggregate_values(window.iter().map(|sample| sample.value), op),
            _ if window.len() < 2 => None,
            Self::Increase => Some(counter_increase(window)),
            Self::Rate => {
                let first = window.first()?;
                let last = window.last()?;
                let elapsed =
                    (last.timestamp_ns.checked_sub(first.timestamp_ns)? as f64) / 1_000_000_000.0;
                if elapsed <= 0.0 {
                    None
                } else {
                    Some(counter_increase(window) / elapsed)
                }
            }
            Self::IRate => {
                let previous = window[window.len() - 2];
                let last = window[window.len() - 1];
                let elapsed = (last.timestamp_ns.checked_sub(previous.timestamp_ns)? as f64)
                    / 1_000_000_000.0;
                if elapsed <= 0.0 {
                    return None;
                }
                let delta = if last.value >= previous.value {
                    last.value - previous.value
                } else {
                    last.value
                };
                Some(delta / elapsed)
            }
        }
    }
}

fn counter_increase(samples: &[PromRangeValue]) -> f64 {
    samples
        .windows(2)
        .map(|pair| {
            let previous = pair[0].value;
            let current = pair[1].value;
            if current >= previous {
                current - previous
            } else {
                current
            }
        })
        .sum()
}

fn aggregate_vector(
    samples: Vec<PromVectorSample>,
    op: PromAggregateOp,
    grouping: PromGrouping,
) -> Vec<PromVectorSample> {
    let mut groups: BTreeMap<Vec<(String, String)>, (BTreeMap<String, String>, Vec<f64>, u64)> =
        BTreeMap::new();
    for sample in samples {
        let labels = aggregate_labels(&sample.labels, &grouping);
        let key = labels
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<Vec<_>>();
        let timestamp = sample.timestamp_ns;
        let entry = groups
            .entry(key)
            .or_insert_with(|| (labels, Vec::new(), timestamp));
        entry.1.push(sample.value);
        entry.2 = entry.2.max(timestamp);
    }

    groups
        .into_values()
        .filter_map(|(labels, values, timestamp_ns)| {
            aggregate_values(values.iter().copied(), op).map(|value| PromVectorSample {
                labels,
                timestamp_ns,
                value,
            })
        })
        .collect()
}

fn aggregate_matrix(
    series: Vec<PromRangeSeries>,
    op: PromAggregateOp,
    grouping: PromGrouping,
) -> Vec<PromRangeSeries> {
    let mut groups: BTreeMap<
        Vec<(String, String)>,
        (BTreeMap<String, String>, BTreeMap<u64, Vec<f64>>),
    > = BTreeMap::new();
    for item in series {
        let labels = aggregate_labels(&item.labels, &grouping);
        let key = labels
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<Vec<_>>();
        let entry = groups
            .entry(key)
            .or_insert_with(|| (labels, BTreeMap::new()));
        for value in item.values {
            entry
                .1
                .entry(value.timestamp_ns)
                .or_default()
                .push(value.value);
        }
    }

    groups
        .into_values()
        .map(|(labels, by_timestamp)| PromRangeSeries {
            labels,
            values: by_timestamp
                .into_iter()
                .filter_map(|(timestamp_ns, values)| {
                    aggregate_values(values.iter().copied(), op).map(|value| PromRangeValue {
                        timestamp_ns,
                        value,
                    })
                })
                .collect(),
        })
        .filter(|series| !series.values.is_empty())
        .collect()
}

fn aggregate_labels(
    labels: &BTreeMap<String, String>,
    grouping: &PromGrouping,
) -> BTreeMap<String, String> {
    match grouping {
        PromGrouping::None => BTreeMap::new(),
        PromGrouping::By(names) => names
            .iter()
            .filter_map(|name| labels.get(name).map(|value| (name.clone(), value.clone())))
            .collect(),
        PromGrouping::Without(names) => labels
            .iter()
            .filter(|(name, _)| name.as_str() != "__name__" && !names.contains(name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
    }
}

fn aggregate_values(
    values: impl ExactSizeIterator<Item = f64> + Clone,
    op: PromAggregateOp,
) -> Option<f64> {
    let count = values.len();
    if count == 0 {
        return None;
    }
    match op {
        PromAggregateOp::Sum => Some(values.sum()),
        PromAggregateOp::Avg => {
            let sum = values.clone().sum::<f64>();
            if sum.is_infinite() {
                let scaled_sum = values.map(|value| value / f64::MAX).sum::<f64>();
                Some(scaled_sum / count as f64 * f64::MAX)
            } else {
                Some(sum / count as f64)
            }
        }
        PromAggregateOp::Min => values.reduce(f64::min),
        PromAggregateOp::Max => values.reduce(f64::max),
        PromAggregateOp::Count => Some(count as f64),
    }
}

fn histogram_quantile_vector(
    quantile: f64,
    samples: Vec<PromVectorSample>,
) -> Vec<PromVectorSample> {
    let mut groups: BTreeMap<
        Vec<(String, String)>,
        (BTreeMap<String, String>, Vec<(f64, f64)>, u64),
    > = BTreeMap::new();
    for sample in samples {
        let Some(le) = sample
            .labels
            .get("le")
            .and_then(|value| parse_histogram_le(value))
        else {
            continue;
        };
        let labels = histogram_output_labels(&sample.labels);
        let key = labels
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<Vec<_>>();
        let timestamp = sample.timestamp_ns;
        let entry = groups
            .entry(key)
            .or_insert_with(|| (labels, Vec::new(), timestamp));
        entry.1.push((le, sample.value));
        entry.2 = entry.2.max(timestamp);
    }

    groups
        .into_values()
        .filter_map(|(labels, mut buckets, timestamp_ns)| {
            histogram_quantile(quantile, &mut buckets).map(|value| PromVectorSample {
                labels,
                timestamp_ns,
                value,
            })
        })
        .collect()
}

fn histogram_quantile_matrix(quantile: f64, series: Vec<PromRangeSeries>) -> Vec<PromRangeSeries> {
    let mut groups: BTreeMap<
        Vec<(String, String)>,
        (BTreeMap<String, String>, BTreeMap<u64, Vec<(f64, f64)>>),
    > = BTreeMap::new();
    for item in series {
        let Some(le) = item
            .labels
            .get("le")
            .and_then(|value| parse_histogram_le(value))
        else {
            continue;
        };
        let labels = histogram_output_labels(&item.labels);
        let key = labels
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<Vec<_>>();
        let entry = groups
            .entry(key)
            .or_insert_with(|| (labels, BTreeMap::new()));
        for value in item.values {
            entry
                .1
                .entry(value.timestamp_ns)
                .or_default()
                .push((le, value.value));
        }
    }

    groups
        .into_values()
        .map(|(labels, by_timestamp)| PromRangeSeries {
            labels,
            values: by_timestamp
                .into_iter()
                .filter_map(|(timestamp_ns, mut buckets)| {
                    histogram_quantile(quantile, &mut buckets).map(|value| PromRangeValue {
                        timestamp_ns,
                        value,
                    })
                })
                .collect(),
        })
        .filter(|series| !series.values.is_empty())
        .collect()
}

fn histogram_output_labels(labels: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    labels
        .iter()
        .filter(|(name, _)| name.as_str() != "__name__" && name.as_str() != "le")
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn parse_histogram_le(value: &str) -> Option<f64> {
    if value.eq_ignore_ascii_case("+inf") || value.eq_ignore_ascii_case("inf") {
        Some(f64::INFINITY)
    } else {
        value.parse::<f64>().ok().filter(|v| v.is_finite())
    }
}

fn histogram_quantile(quantile: f64, buckets: &mut [(f64, f64)]) -> Option<f64> {
    if buckets.is_empty() {
        return None;
    }
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let total = buckets.last()?.1;
    if total <= 0.0 {
        return None;
    }
    let rank = quantile * total;
    let mut previous_bound = 0.0;
    let mut previous_count = 0.0;
    for (bound, count) in buckets.iter().copied() {
        if count < rank {
            if bound.is_finite() {
                previous_bound = bound;
            }
            previous_count = count;
            continue;
        }
        if !bound.is_finite() {
            return Some(previous_bound);
        }
        let bucket_count = count - previous_count;
        if bucket_count <= 0.0 {
            return Some(bound);
        }
        let fraction = (rank - previous_count) / bucket_count;
        return Some(previous_bound + (bound - previous_bound) * fraction.clamp(0.0, 1.0));
    }
    buckets
        .iter()
        .rev()
        .find_map(|(bound, _)| bound.is_finite().then_some(*bound))
}

fn apply_instant_arithmetic(
    left: PromInstantEval,
    right: PromInstantEval,
    op: PromArithmeticOp,
) -> RedDBResult<PromInstantEval> {
    match (left, right) {
        (PromInstantEval::Scalar(left), PromInstantEval::Scalar(right)) => {
            arithmetic_values(left, right, op).map(PromInstantEval::Scalar)
        }
        (PromInstantEval::Vector(samples), PromInstantEval::Scalar(scalar)) => Ok(
            PromInstantEval::Vector(apply_vector_scalar(samples, scalar, op, false)),
        ),
        (PromInstantEval::Scalar(scalar), PromInstantEval::Vector(samples)) => Ok(
            PromInstantEval::Vector(apply_vector_scalar(samples, scalar, op, true)),
        ),
        (PromInstantEval::Vector(_), PromInstantEval::Vector(_)) => Err(RedDBError::Query(
            "unsupported PromQL vector matching: only vector-scalar arithmetic is supported"
                .to_string(),
        )),
    }
}

fn apply_range_arithmetic(
    left: PromRangeEval,
    right: PromRangeEval,
    op: PromArithmeticOp,
) -> RedDBResult<PromRangeEval> {
    match (left, right) {
        (PromRangeEval::Scalar(left), PromRangeEval::Scalar(right)) => {
            arithmetic_values(left, right, op).map(PromRangeEval::Scalar)
        }
        (PromRangeEval::Matrix(series), PromRangeEval::Scalar(scalar)) => Ok(
            PromRangeEval::Matrix(apply_matrix_scalar(series, scalar, op, false)),
        ),
        (PromRangeEval::Scalar(scalar), PromRangeEval::Matrix(series)) => Ok(
            PromRangeEval::Matrix(apply_matrix_scalar(series, scalar, op, true)),
        ),
        (PromRangeEval::Matrix(_), PromRangeEval::Matrix(_)) => Err(RedDBError::Query(
            "unsupported PromQL vector matching: only vector-scalar arithmetic is supported"
                .to_string(),
        )),
    }
}

fn apply_vector_scalar(
    samples: Vec<PromVectorSample>,
    scalar: f64,
    op: PromArithmeticOp,
    scalar_on_left: bool,
) -> Vec<PromVectorSample> {
    samples
        .into_iter()
        .filter_map(|mut sample| {
            let value = if scalar_on_left {
                arithmetic_values(scalar, sample.value, op).ok()?
            } else {
                arithmetic_values(sample.value, scalar, op).ok()?
            };
            sample.value = value;
            Some(sample)
        })
        .collect()
}

fn apply_matrix_scalar(
    series: Vec<PromRangeSeries>,
    scalar: f64,
    op: PromArithmeticOp,
    scalar_on_left: bool,
) -> Vec<PromRangeSeries> {
    series
        .into_iter()
        .map(|mut item| {
            item.values = item
                .values
                .into_iter()
                .filter_map(|mut value| {
                    value.value = if scalar_on_left {
                        arithmetic_values(scalar, value.value, op).ok()?
                    } else {
                        arithmetic_values(value.value, scalar, op).ok()?
                    };
                    Some(value)
                })
                .collect();
            item
        })
        .filter(|item| !item.values.is_empty())
        .collect()
}

fn arithmetic_values(left: f64, right: f64, op: PromArithmeticOp) -> RedDBResult<f64> {
    let value = match op {
        PromArithmeticOp::Add => left + right,
        PromArithmeticOp::Sub => left - right,
        PromArithmeticOp::Mul => left * right,
        PromArithmeticOp::Div => {
            if right == 0.0 {
                return Err(RedDBError::Query(
                    "unsupported PromQL arithmetic: division by zero".to_string(),
                ));
            }
            left / right
        }
    };
    if value.is_finite() {
        Ok(value)
    } else {
        Err(RedDBError::Query(
            "unsupported PromQL arithmetic produced a non-finite value".to_string(),
        ))
    }
}

fn prometheus_matrix_response(series: Vec<PromRangeSeries>) -> HttpResponse {
    let result = series
        .into_iter()
        .map(|series| {
            let mut object = Map::new();
            object.insert("metric".to_string(), string_map_json(series.labels));
            object.insert(
                "values".to_string(),
                JsonValue::Array(
                    series
                        .values
                        .into_iter()
                        .map(|value| {
                            JsonValue::Array(vec![
                                prometheus_timestamp_json(value.timestamp_ns),
                                JsonValue::String(format_prometheus_value(value.value)),
                            ])
                        })
                        .collect(),
                ),
            );
            JsonValue::Object(object)
        })
        .collect::<Vec<_>>();

    let mut data = Map::new();
    data.insert(
        "resultType".to_string(),
        JsonValue::String("matrix".to_string()),
    );
    data.insert("result".to_string(), JsonValue::Array(result));

    let mut root = Map::new();
    root.insert(
        "status".to_string(),
        JsonValue::String("success".to_string()),
    );
    root.insert("data".to_string(), JsonValue::Object(data));
    json_response(200, JsonValue::Object(root))
}

fn prometheus_scalar_response(value: f64) -> HttpResponse {
    let mut data = Map::new();
    data.insert(
        "resultType".to_string(),
        JsonValue::String("scalar".to_string()),
    );
    data.insert(
        "result".to_string(),
        JsonValue::Array(vec![
            crate::json!(0.0),
            JsonValue::String(format_prometheus_value(value)),
        ]),
    );

    let mut root = Map::new();
    root.insert(
        "status".to_string(),
        JsonValue::String("success".to_string()),
    );
    root.insert("data".to_string(), JsonValue::Object(data));
    json_response(200, JsonValue::Object(root))
}

fn prometheus_query_error_response(err: RedDBError) -> HttpResponse {
    match err {
        RedDBError::Query(message) => prometheus_error_response(422, "bad_data", message),
        RedDBError::ReadOnly(message) => prometheus_error_response(403, "forbidden", message),
        other => prometheus_error_response(500, "internal", other.to_string()),
    }
}

fn prometheus_error_response(
    status: u16,
    error_type: &str,
    error: impl Into<String>,
) -> HttpResponse {
    let mut root = Map::new();
    root.insert("status".to_string(), JsonValue::String("error".to_string()));
    root.insert(
        "errorType".to_string(),
        JsonValue::String(error_type.to_string()),
    );
    root.insert("error".to_string(), JsonValue::String(error.into()));
    json_response(status, JsonValue::Object(root))
}

fn string_map_json(map: BTreeMap<String, String>) -> JsonValue {
    JsonValue::Object(
        map.into_iter()
            .map(|(name, value)| (name, JsonValue::String(value)))
            .collect(),
    )
}

fn format_prometheus_value(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

fn percent_decode(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        match bytes[idx] {
            b'+' => {
                out.push(b' ');
                idx += 1;
            }
            b'%' => {
                if idx + 2 >= bytes.len() {
                    return Err("truncated percent escape".to_string());
                }
                let high = hex_value(bytes[idx + 1])
                    .ok_or_else(|| "invalid percent escape".to_string())?;
                let low = hex_value(bytes[idx + 2])
                    .ok_or_else(|| "invalid percent escape".to_string())?;
                out.push((high << 4) | low);
                idx += 3;
            }
            byte => {
                out.push(byte);
                idx += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|err| err.to_string())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn validate_remote_write_headers(headers: &BTreeMap<String, String>) -> RedDBResult<()> {
    let content_encoding = headers
        .get("content-encoding")
        .map(String::as_str)
        .unwrap_or_default();
    if !content_encoding.eq_ignore_ascii_case("snappy") {
        return Err(RedDBError::Query(
            "remote_write requires Content-Encoding: snappy".to_string(),
        ));
    }

    let content_type = headers
        .get("content-type")
        .map(String::as_str)
        .unwrap_or_default();
    if !content_type
        .to_ascii_lowercase()
        .starts_with("application/x-protobuf")
    {
        return Err(RedDBError::Query(
            "remote_write requires Content-Type: application/x-protobuf".to_string(),
        ));
    }

    let version = headers
        .get("x-prometheus-remote-write-version")
        .map(String::as_str)
        .unwrap_or_default();
    if version != "0.1.0" {
        return Err(RedDBError::Query(
            "remote_write requires X-Prometheus-Remote-Write-Version: 0.1.0".to_string(),
        ));
    }
    Ok(())
}

fn resolve_metrics_collection(
    runtime: &RedDBRuntime,
    query: &BTreeMap<String, String>,
) -> RedDBResult<String> {
    if let Some(collection) = query.get("collection") {
        return Ok(collection.clone());
    }
    let metrics = runtime
        .db()
        .collection_contracts()
        .into_iter()
        .filter(|contract| contract.declared_model == CollectionModel::METRICS)
        .map(|contract| contract.name)
        .collect::<Vec<_>>();
    match metrics.as_slice() {
        [collection] => Ok(collection.clone()),
        [] => Err(RedDBError::Query(
            "remote_write requires a metrics collection; pass ?collection=<name>".to_string(),
        )),
        _ => Err(RedDBError::Query(
            "remote_write requires ?collection=<name> when multiple metrics collections exist"
                .to_string(),
        )),
    }
}

fn decode_metric_batch(
    runtime: &RedDBRuntime,
    collection: &str,
    scope: &MetricsRequestScope,
    request: PromWriteRequest,
) -> RedDBResult<DecodedMetricBatch> {
    let tenant = &scope.tenant;
    let namespace = &scope.namespace;
    let mut entities = Vec::new();
    let mut accepted_series = 0_u64;
    let mut accepted_samples = 0_u64;
    let mut rejected_series = 0_u64;
    let mut rejected_samples = 0_u64;
    let mut cardinality_budget_rejected_series = 0_u64;
    let series_budget = metrics_series_budget_per_metric();
    let mut admitted_counts: HashMap<String, usize> = HashMap::new();
    let mut known_series = if series_budget.is_some() {
        existing_metrics_series_keys(runtime, collection)?
    } else {
        HashSet::new()
    };

    for series in request.timeseries {
        if !series.histograms.is_empty() {
            return Err(RedDBError::Query(
                "remote_write native histograms are not supported in metrics v0".to_string(),
            ));
        }
        let (metric, mut tags) = decode_labels(series.labels)?;
        tags.insert("__tenant_id".to_string(), tenant.clone());
        tags.insert("__namespace".to_string(), namespace.clone());
        let kind = if metric.ends_with("_total")
            || metric.ends_with("_bucket")
            || metric.ends_with("_sum")
            || metric.ends_with("_count")
        {
            "counter"
        } else {
            "gauge"
        };
        tags.insert("__reddb_kind".to_string(), kind.to_string());

        // Sorting and formatting the label set is only needed for admission control.
        let candidate = series_budget.map(|limit| (limit, metrics_series_key(&metric, &tags)));
        if let Some((budget, series_key)) = candidate.filter(|(_, key)| !known_series.contains(key))
        {
            let budget_key = format!("{tenant}\n{namespace}\n{metric}");
            let current = match admitted_counts.get(&budget_key).copied() {
                Some(count) => count,
                None => {
                    let count = known_series
                        .iter()
                        .filter(|key| {
                            key.starts_with(&format!("{metric}\n"))
                                && key.contains(&format!("__tenant_id={tenant}"))
                                && key.contains(&format!("__namespace={namespace}"))
                        })
                        .count();
                    admitted_counts.insert(budget_key.clone(), count);
                    count
                }
            };
            if current >= budget {
                rejected_series += 1;
                rejected_samples += series.samples.len() as u64;
                cardinality_budget_rejected_series += 1;
                continue;
            }
            admitted_counts.insert(budget_key, current + 1);
            known_series.insert(series_key);
        }

        let sample_count = series.samples.len();
        if sample_count > 0 {
            accepted_series += 1;
        }
        for (index, sample) in series.samples.into_iter().enumerate() {
            if sample.timestamp < 0 {
                return Err(RedDBError::Query(
                    "remote_write sample timestamp must be non-negative".to_string(),
                ));
            }
            if !sample.value.is_finite() && !is_prometheus_stale_marker(sample.value) {
                return Err(RedDBError::Query(format!(
                    "remote_write sample at {} ms must be finite or a Prometheus stale marker",
                    sample.timestamp
                )));
            }
            let timestamp_ns = (sample.timestamp as u64)
                .checked_mul(1_000_000)
                .ok_or_else(|| {
                    RedDBError::Query(
                        "remote_write sample timestamp overflows nanoseconds".to_string(),
                    )
                })?;
            let entity = UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                    series: collection.to_string(),
                    metric: metric.clone(),
                })),
                EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                    metric: metric.clone(),
                    series_id: None,
                    timestamp_ns,
                    value: sample.value,
                    // A typical scrape has just one sample per label set.
                    tags: if index + 1 == sample_count {
                        std::mem::take(&mut tags)
                    } else {
                        tags.clone()
                    },
                    fields: HashMap::new(),
                })),
            );
            entities.push(entity);
            accepted_samples += 1;
        }
    }

    Ok(DecodedMetricBatch {
        entities,
        stats: MetricBatchStats {
            accepted_series,
            accepted_samples,
            rejected_series,
            rejected_samples,
            cardinality_budget_rejected_series,
        },
    })
}

fn metrics_series_budget_per_metric() -> Option<usize> {
    std::env::var("REDDB_METRICS_MAX_SERIES_PER_METRIC")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
}

fn decompress_remote_write(body: &[u8]) -> RedDBResult<Vec<u8>> {
    snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|err| RedDBError::Query(format!("invalid remote_write snappy body: {err}")))
}

impl RedDBRuntime {
    fn decode_remote_write(
        &self,
        collection: &str,
        scope: &MetricsRequestScope,
        decoded: &[u8],
    ) -> RedDBResult<DecodedMetricBatch> {
        let request = PromWriteRequest::decode(decoded).map_err(|err| {
            RedDBError::Query(format!("invalid remote_write protobuf body: {err}"))
        })?;
        let rejected_samples = request
            .timeseries
            .iter()
            .map(|s| s.samples.len() as u64)
            .sum();
        let rejected_series = request.timeseries.len() as u64;
        let batch = decode_metric_batch(self, collection, scope, request).inspect_err(|_| {
            self.record_metrics_ingest(0, 0, rejected_samples, rejected_series);
        })?;
        self.record_metrics_tenant_activity(&scope.tenant, &scope.namespace, "ingest");
        Ok(batch)
    }

    pub(crate) fn insert_cluster_metrics(
        &self,
        collection: &str,
        write: reddb_grpc_proto::supervisor::ClusterMetricsWrite,
    ) -> RedDBResult<Vec<EntityId>> {
        let contract = self
            .db()
            .collection_contract(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.to_string()))?;
        if contract.declared_model != CollectionModel::METRICS {
            return Err(RedDBError::Query(format!(
                "collection '{collection}' is not a metrics collection"
            )));
        }
        let scope = MetricsRequestScope {
            tenant: write.tenant,
            namespace: write.namespace,
            allowed_collections: None,
        };
        let decoded = decompress_remote_write(&write.snappy_write_request)?;
        let batch = self.decode_remote_write(collection, &scope, &decoded)?;
        let ids = if batch.entities.is_empty() {
            Vec::new()
        } else {
            let ids = self.insert_metrics_samples(collection, batch.entities)?;
            materialize_metrics_rollups(self, collection, &contract)?;
            ids
        };
        batch.stats.record(self);
        Ok(ids)
    }

    pub(crate) fn insert_metrics_samples(
        &self,
        collection: &str,
        mut entities: Vec<UnifiedEntity>,
    ) -> RedDBResult<Vec<EntityId>> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let sizes = entities
            .iter()
            .map(crate::storage::unified::memory_size::entity_bytes);
        self.check_memory_line(collection, sizes.sum::<usize>() as u64)?;
        let store = self.db().store();
        let ids = if let Some(xid) = self.write_xid(collection) {
            for entity in &mut entities {
                entity.set_xmin(xid);
                self.stamp_vcs_creation(collection, entity)?;
            }
            let ids = store.bulk_insert(collection, entities)?;
            self.cdc_emit_insert_batch_no_cache_invalidate(collection, &ids, "timeseries")?;
            ids
        } else if self.vcs_is_versioned(collection)? {
            let _publication = store.vault_publication_lock.lock();
            self.with_versioned_graph_insert(|| {
                let xid = self
                    .write_xid(collection)
                    .or_else(|| self.graph_insert_xid())
                    .expect("versioned writer");
                for entity in &mut entities {
                    entity.set_xmin(xid);
                    self.stamp_vcs_creation(collection, entity)?;
                }
                Ok(store.bulk_insert(collection, entities)?)
            })?
        } else {
            store.bulk_insert(collection, entities)?
        };
        self.invalidate_result_cache();
        Ok(ids)
    }
}

fn for_each_visible_metrics_point(
    runtime: &RedDBRuntime,
    collection: &str,
    time_range: Option<(u64, u64)>,
    mut visit: impl FnMut(&crate::storage::TimeSeriesData),
) -> RedDBResult<()> {
    let store = runtime.db().store();
    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    let (snapshot, _retention) = runtime.native_read_snapshot()?;
    if runtime.visit_sealed_timeseries_points(collection, &manager, &snapshot, &mut visit)? {
        return Ok(());
    }
    let time_filter =
        time_range
            .filter(|range| *range != (0, u64::MAX))
            .map(
                |(start_ns, end_ns)| reddb_engine::storage::metadata_codec::SealedTimeFilter {
                    column: None,
                    start_ns,
                    end_ns,
                },
            );
    manager.try_scan_for_each_in_time_range(
        Some(&snapshot),
        usize::MAX,
        time_filter,
        |entity| {
            if let EntityData::TimeSeries(point) = &entity.data {
                visit(point);
            }
            true
        },
    )?;
    Ok(())
}

fn existing_metrics_series_keys(
    runtime: &RedDBRuntime,
    collection: &str,
) -> RedDBResult<HashSet<String>> {
    let mut keys = HashSet::new();
    for_each_visible_metrics_point(runtime, collection, None, |point| {
        keys.insert(metrics_series_key(&point.metric, &point.tags));
    })?;
    Ok(keys)
}

#[derive(Debug, Clone)]
struct MetricsRollupPolicy {
    target: String,
    aggregation: String,
    bucket_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RollupKey {
    metric: String,
    bucket_ns: u64,
    tags: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
struct RollupAccumulator {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
}

impl RollupAccumulator {
    fn new(value: f64) -> Self {
        Self {
            count: 1,
            sum: value,
            min: value,
            max: value,
        }
    }

    fn push(&mut self, value: f64) {
        self.count = self.count.saturating_add(1);
        self.sum += value;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    fn value(&self, aggregation: &str) -> f64 {
        match aggregation {
            "sum" => self.sum,
            "min" => self.min,
            "max" => self.max,
            "count" => self.count as f64,
            _ => self.sum / self.count.max(1) as f64,
        }
    }
}

fn materialize_metrics_rollups(
    runtime: &RedDBRuntime,
    raw_collection: &str,
    contract: &crate::physical::CollectionContract,
) -> RedDBResult<()> {
    // Shared rollups cannot represent independent branch snapshots. Versioned
    // reads use retained raw samples, including after a merge or hard reset.
    if runtime.vcs_is_versioned(raw_collection)? {
        return Ok(());
    }
    let policies = metrics_rollup_policies(contract);
    if policies.is_empty() {
        return Ok(());
    }

    let store = runtime.db().store();
    let Some(raw_manager) = store.get_collection(raw_collection) else {
        return Ok(());
    };
    let raw_points =
        raw_manager.query_all(|entity| matches!(entity.data, EntityData::TimeSeries(_)));

    for policy in policies {
        let rollup_collection = metrics_rollup_collection(raw_collection, &policy.target);
        if store.get_collection(&rollup_collection).is_none() {
            crate::runtime::ddl::polymorphic_resolver::create_if_missing(
                &runtime.db(),
                &rollup_collection,
                crate::catalog::CollectionModel::TIME_SERIES,
            )?;
        }
        if let Some(manager) = store.get_collection(&rollup_collection) {
            for entity in manager.query_all(|_| true) {
                store
                    .delete(&rollup_collection, entity.id)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }

        let mut buckets = BTreeMap::<RollupKey, RollupAccumulator>::new();
        for entity in &raw_points {
            let EntityData::TimeSeries(point) = &entity.data else {
                continue;
            };
            if !point.value.is_finite() {
                continue;
            }
            let bucket_ns = (point.timestamp_ns / policy.bucket_ns) * policy.bucket_ns;
            let mut tags = point
                .tags
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect::<Vec<_>>();
            tags.sort();
            let key = RollupKey {
                metric: point.metric.clone(),
                bucket_ns,
                tags,
            };
            buckets
                .entry(key)
                .and_modify(|acc| acc.push(point.value))
                .or_insert_with(|| RollupAccumulator::new(point.value));
        }

        let mut entities = Vec::new();
        for (key, accumulator) in buckets {
            let tags = key.tags.into_iter().collect::<HashMap<_, _>>();
            entities.push(UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                    series: rollup_collection.clone(),
                    metric: key.metric.clone(),
                })),
                EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                    metric: key.metric,
                    series_id: None,
                    timestamp_ns: key.bucket_ns,
                    value: accumulator.value(&policy.aggregation),
                    tags,
                    fields: HashMap::new(),
                })),
            ));
        }
        if !entities.is_empty() {
            store
                .bulk_insert(&rollup_collection, entities)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
    }

    Ok(())
}

#[derive(Debug, Clone)]
struct MetricsRangeSource {
    collection: String,
    min_inclusive_ns: Option<u64>,
    max_exclusive_ns: Option<u64>,
}

impl MetricsRangeSource {
    fn contains(&self, timestamp_ns: u64) -> bool {
        self.min_inclusive_ns.is_none_or(|min| timestamp_ns >= min)
            && self.max_exclusive_ns.is_none_or(|max| timestamp_ns < max)
    }
}

fn metrics_range_sources(
    store: &crate::storage::unified::UnifiedStore,
    contract: &crate::physical::CollectionContract,
    range: PromQueryRange,
) -> Vec<MetricsRangeSource> {
    let Some(policy) = metrics_rollup_policies(contract)
        .into_iter()
        .filter(|policy| policy.bucket_ns <= range.step_ns)
        .max_by_key(|policy| policy.bucket_ns)
    else {
        return vec![MetricsRangeSource {
            collection: contract.name.clone(),
            min_inclusive_ns: None,
            max_exclusive_ns: None,
        }];
    };
    let rollup_collection = metrics_rollup_collection(&contract.name, &policy.target);
    if store.get_collection(&rollup_collection).is_none() {
        return vec![MetricsRangeSource {
            collection: contract.name.clone(),
            min_inclusive_ns: None,
            max_exclusive_ns: None,
        }];
    }

    let Some(raw_retention_ms) = contract.metrics_raw_retention_ms else {
        return vec![MetricsRangeSource {
            collection: rollup_collection,
            min_inclusive_ns: None,
            max_exclusive_ns: None,
        }];
    };
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    let cutoff_ns = now_ns.saturating_sub(raw_retention_ms.saturating_mul(1_000_000));
    vec![
        MetricsRangeSource {
            collection: rollup_collection,
            min_inclusive_ns: None,
            max_exclusive_ns: Some(cutoff_ns),
        },
        MetricsRangeSource {
            collection: contract.name.clone(),
            min_inclusive_ns: Some(cutoff_ns),
            max_exclusive_ns: None,
        },
    ]
}

fn metrics_rollup_policies(
    contract: &crate::physical::CollectionContract,
) -> Vec<MetricsRollupPolicy> {
    contract
        .metrics_rollup_policies
        .iter()
        .filter_map(|spec| {
            let parsed = DownsamplePolicy::parse(spec)?;
            if parsed.source != "raw"
                || !is_supported_metrics_rollup_aggregation(&parsed.aggregation)
            {
                return None;
            }
            Some(MetricsRollupPolicy {
                target: parsed.target,
                aggregation: parsed.aggregation,
                bucket_ns: parsed.bucket_ns,
            })
        })
        .collect()
}

fn is_supported_metrics_rollup_aggregation(aggregation: &str) -> bool {
    matches!(aggregation, "avg" | "sum" | "min" | "max" | "count")
}

fn metrics_rollup_collection(raw_collection: &str, target: &str) -> String {
    let sanitized = target
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>();
    format!("red_metrics_rollup_{raw_collection}_{sanitized}")
}

fn metrics_series_key(metric: &str, tags: &HashMap<String, String>) -> String {
    let mut parts = tags
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>();
    parts.sort();
    format!("{metric}\n{}", parts.join("\n"))
}

fn decode_labels(labels: Vec<PromLabel>) -> RedDBResult<(String, HashMap<String, String>)> {
    let mut seen = HashSet::new();
    let mut metric = None;
    let mut tags = HashMap::new();

    for label in labels {
        if label.name.is_empty() {
            return Err(RedDBError::Query(
                "remote_write label name cannot be empty".to_string(),
            ));
        }
        if !seen.insert(label.name.clone()) {
            return Err(RedDBError::Query(format!(
                "remote_write duplicate label name '{}'",
                label.name
            )));
        }
        if label.name == "__name__" {
            if !valid_metric_name(&label.value) {
                return Err(RedDBError::Query(format!(
                    "remote_write invalid metric name '{}'",
                    label.value
                )));
            }
            metric = Some(label.value);
        } else {
            if !valid_label_name(&label.name) {
                return Err(RedDBError::Query(format!(
                    "remote_write invalid label name '{}'",
                    label.name
                )));
            }
            tags.insert(label.name, label.value);
        }
    }

    let metric = metric.ok_or_else(|| {
        RedDBError::Query("remote_write series requires __name__ label".to_string())
    })?;
    Ok((metric, tags))
}

fn valid_metric_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first == '_' || first == ':' || first.is_ascii_alphabetic())
        && chars.all(|ch| ch == '_' || ch == ':' || ch.is_ascii_alphanumeric())
}

fn valid_label_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first == '_' || first.is_ascii_alphabetic())
        && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

#[cfg(test)]
mod prom_timestamp_tests {
    use super::*;

    #[test]
    fn vector_and_matrix_preserve_adjacent_nanoseconds_on_the_wire() {
        let samples = [
            (1_704_067_200_000_999_999, "1704067200.000999999"),
            (1_704_067_200_001_000_000, "1704067200.001"),
            (2_000_000_000, "2"),
            (u64::MAX, "18446744073.709551615"),
        ];
        let vector = prometheus_vector_response(
            samples
                .iter()
                .map(|&(timestamp_ns, _)| PromVectorSample {
                    labels: BTreeMap::new(),
                    timestamp_ns,
                    value: 7.0,
                })
                .collect(),
        );
        let matrix = prometheus_matrix_response(vec![PromRangeSeries {
            labels: BTreeMap::new(),
            values: samples
                .iter()
                .map(|&(timestamp_ns, _)| PromRangeValue {
                    timestamp_ns,
                    value: 7.0,
                })
                .collect(),
        }]);
        for response in [vector, matrix] {
            let body = String::from_utf8_lossy(&response.body);
            for (_, expected) in samples {
                assert!(body.contains(&format!("[{expected},\"7\"]")), "{body}");
            }
        }
    }

    #[test]
    fn absent_labels_compare_as_empty_strings() {
        for (op, value, expected) in [
            ("=", "", true),
            ("!=", "", false),
            ("=", "api", false),
            ("!=", "api", true),
        ] {
            let selector = parse_prom_selector(&format!("up{{service{op}\"{value}\"}}")).unwrap();
            for labels in [
                BTreeMap::new(),
                BTreeMap::from([("service".into(), String::new())]),
            ] {
                assert_eq!(selector_matches(&selector, &labels), expected);
            }
        }
    }

    #[test]
    fn overlapping_windows_charge_repeated_visits_across_functions() {
        let samples = [1, 2, 3, 4].map(|timestamp_ns| PromRangeValue {
            timestamp_ns,
            value: 1.0,
        });
        let sum = PromRangeFunction::OverTime(PromAggregateOp::Sum);
        let mut remaining = 5;
        let first = sum.window(&samples, 3, 3);
        sum.charge_window(first.len(), &mut remaining).unwrap();
        assert_eq!(sum.evaluate(first), Some(3.0));
        let next = sum.window(&samples, 3, 4);
        assert!(sum.charge_window(next.len(), &mut remaining).is_err());
        assert_eq!(remaining, 2);
        PromRangeFunction::IRate
            .charge_window(usize::MAX, &mut remaining)
            .unwrap();
        assert_eq!(remaining, 0);
        assert!(sum.charge_window(0, &mut remaining).is_err());
        let mut remaining = 1;
        PromRangeFunction::OverTime(PromAggregateOp::Count)
            .charge_window(usize::MAX, &mut remaining)
            .unwrap();
        assert_eq!(remaining, 0);
    }

    #[test]
    fn timestamps_round_only_at_nanosecond_precision() {
        for (input, expected) in [
            ("1704067200.001", 1_704_067_200_001_000_000),
            ("1704067200.000999999", 1_704_067_200_000_999_999),
            ("1.704067200001e9", 1_704_067_200_001_000_000),
            ("+1.", 1_000_000_000),
            (".5", 500_000_000),
            ("-0", 0),
            ("1E-3", 1_000_000),
            ("0.00000000049", 0),
            ("0.9999999995", 1_000_000_000),
            ("18446744073.709551615", u64::MAX),
        ] {
            assert_eq!(parse_prom_timestamp_ns(input), Ok(expected), "{input}");
        }
    }

    #[test]
    fn timestamps_reject_invalid_and_out_of_range_input() {
        for input in [
            "",
            ".",
            "1.2.3",
            "1.000000000x",
            "-1",
            "NaN",
            "inf",
            "1e",
            "18446744073.7095516155",
            "18446744073.709551616",
            "1e100",
        ] {
            assert!(parse_prom_timestamp_ns(input).is_err(), "{input}");
        }
    }
}

#[cfg(test)]
mod tenant_scope_tests {
    use super::*;
    use crate::auth::{AuthConfig, AuthStore, Role};
    use std::sync::Arc;

    fn server_with_key(tenant: Option<&str>, username: &str, role: Role) -> (RedDBServer, String) {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store
            .create_user_in_tenant(tenant, username, "pw", role)
            .expect("user");
        let key = store
            .create_api_key_in_tenant(tenant, username, "metrics", role)
            .expect("key")
            .key;
        (RedDBServer::new(runtime).with_auth(store), key)
    }

    #[test]
    fn tenant_bearer_is_authoritative_over_metrics_header() {
        let (server, key) = server_with_key(Some("acme"), "collector", Role::Admin);
        let mut headers = BTreeMap::from([("authorization".to_string(), format!("Bearer {key}"))]);

        let (scope, _) = server
            .metrics_request_scope(&headers, "default")
            .expect("credential tenant");
        assert_eq!(scope.tenant, "acme");

        headers.insert("x-reddb-tenant".to_string(), "globex".to_string());
        assert!(server.metrics_request_scope(&headers, "default").is_err());

        headers.insert("x-reddb-tenant".to_string(), "acme".to_string());
        assert_eq!(
            server
                .metrics_request_scope(&headers, "default")
                .expect("matching header")
                .0
                .tenant,
            "acme"
        );
    }

    #[test]
    fn legacy_platform_admin_can_select_metrics_tenant() {
        let (server, key) = server_with_key(None, "root", Role::Admin);
        let headers = BTreeMap::from([
            ("authorization".to_string(), format!("Bearer {key}")),
            ("x-reddb-tenant".to_string(), "acme".to_string()),
        ]);
        assert_eq!(
            server
                .metrics_request_scope(&headers, "default")
                .expect("legacy admin selector")
                .0
                .tenant,
            "acme"
        );
    }

    fn remote_write_payload(metric: &str, value: f64, ts_ms: i64) -> Vec<u8> {
        let req = PromWriteRequest {
            timeseries: vec![PromTimeSeries {
                labels: vec![
                    PromLabel {
                        name: "__name__".to_string(),
                        value: metric.to_string(),
                    },
                    PromLabel {
                        name: "job".to_string(),
                        value: "app".to_string(),
                    },
                ],
                samples: vec![PromSample {
                    value,
                    timestamp: ts_ms,
                }],
                histograms: Vec::new(),
            }],
        };
        let encoded = req.encode_to_vec();
        snap::raw::Encoder::new()
            .compress_vec(&encoded)
            .expect("snappy compress")
    }

    fn remote_write_request(
        collection: &str,
        bearer: &str,
        tenant: Option<&str>,
        metric: &str,
        value: f64,
        ts_ms: i64,
    ) -> HttpRequest {
        let mut headers = BTreeMap::from([
            ("authorization".to_string(), format!("Bearer {bearer}")),
            ("content-encoding".to_string(), "snappy".to_string()),
            (
                "content-type".to_string(),
                "application/x-protobuf".to_string(),
            ),
            (
                "x-prometheus-remote-write-version".to_string(),
                "0.1.0".to_string(),
            ),
        ]);
        if let Some(t) = tenant {
            headers.insert("x-reddb-tenant".to_string(), t.to_string());
        }
        HttpRequest {
            method: "POST".to_string(),
            path: "/api/v1/write".to_string(),
            query: BTreeMap::from([("collection".to_string(), collection.to_string())]),
            headers,
            body: remote_write_payload(metric, value, ts_ms),
        }
    }

    fn promql_request(
        method: &str,
        path: &str,
        bearer: &str,
        tenant: Option<&str>,
        query: BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpRequest {
        let mut headers =
            BTreeMap::from([("authorization".to_string(), format!("Bearer {bearer}"))]);
        if let Some(t) = tenant {
            headers.insert("x-reddb-tenant".to_string(), t.to_string());
        }
        HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query,
            headers,
            body,
        }
    }

    fn server_with_metrics_and_auth(
        enforcement_mode: crate::auth::enforcement_mode::PolicyEnforcementMode,
    ) -> (RedDBServer, Arc<AuthStore>, String) {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE METRICS m RETENTION 7 d")
            .expect("create metrics m");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store.set_enforcement_mode(enforcement_mode);
        store
            .create_user_in_tenant(None, "admin", "pw", Role::Admin)
            .expect("admin user");
        let admin_key = store
            .create_api_key_in_tenant(None, "admin", "admin-key", Role::Admin)
            .expect("admin key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{"id":"admin-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
                )
                .expect("admin policy"),
            )
            .expect("put admin policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("admin")),
                "admin-all",
            )
            .expect("attach admin policy");
        runtime.set_auth_store(Arc::clone(&store));
        (
            RedDBServer::new(runtime).with_auth(store.clone()),
            store,
            admin_key,
        )
    }

    #[test]
    fn issue_3286_promql_enforces_iam_select_deny_across_tenants_and_default() {
        let (server, store, admin_key) = server_with_metrics_and_auth(
            crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac,
        );

        // Seed metrics in tenant A, tenant B, and default tenant as admin.
        for (tenant, val) in [(Some("A"), 11.0), (Some("B"), 22.0), (None, 33.0)] {
            let res = server.route(remote_write_request(
                "m",
                &admin_key,
                tenant,
                "up",
                val,
                1_700_000_060_000,
            ));
            assert_eq!(res.status, 204, "admin seed write failed: {:?}", res.body);
        }

        // Exact #3286 principal: role=write, tenant=None, allow metrics:cross-tenant + insert,
        // explicit deny select/update/delete on table:* and metrics:*.
        store
            .create_user_in_tenant(None, "w", "pw", Role::Write)
            .expect("writer user");
        let w_key = store
            .create_api_key_in_tenant(None, "w", "ingest", Role::Write)
            .expect("writer key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{
                        "id":"write-only-ingestor",
                        "version":1,
                        "statements":[
                            {
                                "effect":"allow",
                                "actions":["metrics:cross-tenant","insert"],
                                "resources":["metrics:*","table:m","database:*"]
                            },
                            {
                                "effect":"deny",
                                "actions":["select","update","delete"],
                                "resources":["table:*","metrics:*"]
                            }
                        ]
                    }"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("w")),
                "write-only-ingestor",
            )
            .expect("attach policy");

        // 1. remote_write MUST still succeed (204) for tenant A and default.
        let write_a = server.route(remote_write_request(
            "m",
            &w_key,
            Some("A"),
            "up",
            12.0,
            1_700_000_120_000,
        ));
        assert_eq!(
            write_a.status, 204,
            "write-only key must still write to tenant A"
        );
        let write_default = server.route(remote_write_request(
            "m",
            &w_key,
            None,
            "up",
            34.0,
            1_700_000_120_000,
        ));
        assert_eq!(
            write_default.status, 204,
            "write-only key must still write to default"
        );

        // 2. SQL SELECT MUST be denied (403).
        let sql_res = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/query".to_string(),
            query: BTreeMap::new(),
            headers: BTreeMap::from([
                ("authorization".to_string(), format!("Bearer {w_key}")),
                ("content-type".to_string(), "application/json".to_string()),
                ("x-reddb-tenant".to_string(), "A".to_string()),
            ]),
            body: br#"{"query":"SELECT metric FROM m LIMIT 1"}"#.to_vec(),
        });
        assert_eq!(sql_res.status, 403, "SQL SELECT must be denied");

        // 3. EVERY PromQL instant & range query (GET/POST, /api/v1 & /prometheus/api/v1,
        // with x-reddb-tenant: A, with x-reddb-tenant: B, and without header) MUST return 403.
        let instant_query = BTreeMap::from([("query".to_string(), "up".to_string())]);
        let range_query = BTreeMap::from([
            ("query".to_string(), "up".to_string()),
            ("start".to_string(), "1700000000".to_string()),
            ("end".to_string(), "1700000180".to_string()),
            ("step".to_string(), "60".to_string()),
        ]);
        for tenant in [Some("A"), Some("B"), None] {
            for path in ["/api/v1/query", "/prometheus/api/v1/query"] {
                let get_res = server.route(promql_request(
                    "GET",
                    path,
                    &w_key,
                    tenant,
                    instant_query.clone(),
                    Vec::new(),
                ));
                assert_eq!(
                    get_res.status,
                    403,
                    "GET {path} tenant={tenant:?} must be denied: {}",
                    String::from_utf8_lossy(&get_res.body)
                );
                assert!(
                    String::from_utf8_lossy(&get_res.body).contains("\"forbidden\""),
                    "expected forbidden errorType on GET {path}"
                );

                let post_res = server.route(promql_request(
                    "POST",
                    path,
                    &w_key,
                    tenant,
                    BTreeMap::new(),
                    b"query=up".to_vec(),
                ));
                assert_eq!(
                    post_res.status, 403,
                    "POST {path} tenant={tenant:?} must be denied"
                );
            }
            for path in ["/api/v1/query_range", "/prometheus/api/v1/query_range"] {
                let get_res = server.route(promql_request(
                    "GET",
                    path,
                    &w_key,
                    tenant,
                    range_query.clone(),
                    Vec::new(),
                ));
                assert_eq!(
                    get_res.status, 403,
                    "GET {path} tenant={tenant:?} must be denied"
                );
                let post_res = server.route(promql_request(
                    "POST",
                    path,
                    &w_key,
                    tenant,
                    BTreeMap::new(),
                    b"query=up&start=1700000000&end=1700000180&step=60".to_vec(),
                ));
                assert_eq!(
                    post_res.status, 403,
                    "POST {path} tenant={tenant:?} must be denied"
                );
            }
            // Even scalar PromQL queries must be blocked when select on metrics is denied.
            let scalar_res = server.route(promql_request(
                "GET",
                "/api/v1/query",
                &w_key,
                tenant,
                BTreeMap::from([("query".to_string(), "1".to_string())]),
                Vec::new(),
            ));
            assert_eq!(scalar_res.status, 403, "scalar PromQL query must be denied");
        }
    }

    #[test]
    fn issue_3286_policy_only_mode_denies_promql_without_explicit_deny() {
        let (server, store, admin_key) = server_with_metrics_and_auth(
            crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
        );
        let seed = server.route(remote_write_request(
            "m",
            &admin_key,
            Some("A"),
            "up",
            1.0,
            1_700_000_060_000,
        ));
        assert_eq!(seed.status, 204);

        // Policy grants ONLY metrics:cross-tenant + insert, NO explicit deny statement.
        store
            .create_user_in_tenant(None, "ingestor", "pw", Role::Write)
            .expect("ingestor");
        let key = store
            .create_api_key_in_tenant(None, "ingestor", "k", Role::Write)
            .expect("key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{
                        "id":"insert-only",
                        "version":1,
                        "statements":[
                            {
                                "effect":"allow",
                                "actions":["metrics:cross-tenant","insert"],
                                "resources":["metrics:*","table:m"]
                            }
                        ]
                    }"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("ingestor")),
                "insert-only",
            )
            .expect("attach");

        assert_eq!(
            server
                .route(remote_write_request(
                    "m",
                    &key,
                    Some("A"),
                    "up",
                    2.0,
                    1_700_000_120_000,
                ))
                .status,
            204
        );
        for tenant in [Some("A"), None] {
            let q = server.route(promql_request(
                "GET",
                "/api/v1/query",
                &key,
                tenant,
                BTreeMap::from([("query".to_string(), "up".to_string())]),
                Vec::new(),
            ));
            assert_eq!(
                q.status, 403,
                "PolicyOnly must default-deny PromQL select (tenant={tenant:?})"
            );
            let qr = server.route(promql_request(
                "GET",
                "/api/v1/query_range",
                &key,
                tenant,
                BTreeMap::from([
                    ("query".to_string(), "up".to_string()),
                    ("start".to_string(), "1700000000".to_string()),
                    ("end".to_string(), "1700000180".to_string()),
                    ("step".to_string(), "60".to_string()),
                ]),
                Vec::new(),
            ));
            assert_eq!(
                qr.status, 403,
                "PolicyOnly must default-deny PromQL query_range (tenant={tenant:?})"
            );
        }
    }

    #[test]
    fn issue_3286_table_scoped_policy_blocks_and_filters_metrics_collections() {
        let (server, store, admin_key) = server_with_metrics_and_auth(
            crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
        );
        server
            .runtime
            .execute_query("CREATE METRICS m_secret RETENTION 7 d")
            .expect("create m_secret");

        assert_eq!(
            server
                .route(remote_write_request(
                    "m",
                    &admin_key,
                    Some("A"),
                    "pub_metric",
                    7.0,
                    1_700_000_060_000,
                ))
                .status,
            204
        );
        assert_eq!(
            server
                .route(remote_write_request(
                    "m_secret",
                    &admin_key,
                    Some("A"),
                    "sec_metric",
                    99.0,
                    1_700_000_060_000,
                ))
                .status,
            204
        );

        // User 1: denies select on table:* (without naming metrics:* in the deny).
        store
            .create_user_in_tenant(None, "deny_tables", "pw", Role::Write)
            .expect("user");
        let deny_key = store
            .create_api_key_in_tenant(None, "deny_tables", "k", Role::Write)
            .expect("key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{
                        "id":"deny-table-select",
                        "version":1,
                        "statements":[
                            {"effect":"allow","actions":["metrics:cross-tenant","select"],"resources":["metrics:*"]},
                            {"effect":"deny","actions":["select"],"resources":["table:*"]}
                        ]
                    }"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(
                    "deny_tables",
                )),
                "deny-table-select",
            )
            .expect("attach");
        let res = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &deny_key,
            Some("A"),
            BTreeMap::from([("query".to_string(), "pub_metric".to_string())]),
            Vec::new(),
        ));
        assert_eq!(
            res.status, 403,
            "deny select on table:* must block PromQL even when metrics:* is allowed"
        );

        // User 2: allowed to read m, explicitly denied on m_secret.
        store
            .create_user_in_tenant(None, "partial_reader", "pw", Role::Read)
            .expect("partial");
        let partial_key = store
            .create_api_key_in_tenant(None, "partial_reader", "k", Role::Read)
            .expect("key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{
                        "id":"partial-metrics-read",
                        "version":1,
                        "statements":[
                            {"effect":"allow","actions":["metrics:cross-tenant","select"],"resources":["metrics:*","table:m"]},
                            {"effect":"deny","actions":["select"],"resources":["table:m_secret"]}
                        ]
                    }"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(
                    "partial_reader",
                )),
                "partial-metrics-read",
            )
            .expect("attach");

        let pub_res = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &partial_key,
            Some("A"),
            BTreeMap::from([("query".to_string(), "pub_metric".to_string())]),
            Vec::new(),
        ));
        assert_eq!(pub_res.status, 200);
        let pub_body = String::from_utf8_lossy(&pub_res.body);
        assert!(
            pub_body.contains("\"pub_metric\""),
            "expected pub_metric: {pub_body}"
        );

        let metric_names = |key| {
            server.route(promql_request(
                "GET",
                "/api/v1/label/__name__/values",
                key,
                Some("A"),
                BTreeMap::new(),
                Vec::new(),
            ))
        };
        assert_eq!(metric_names(&deny_key).status, 403);
        let visible = metric_names(&partial_key);
        assert_eq!(visible.status, 200);
        let body = String::from_utf8_lossy(&visible.body);
        assert!(
            body.contains("\"pub_metric\"") && !body.contains("sec_metric"),
            "{body}"
        );

        let sec_res = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &partial_key,
            Some("A"),
            BTreeMap::from([("query".to_string(), "sec_metric".to_string())]),
            Vec::new(),
        ));
        assert_eq!(sec_res.status, 200);
        let sec_body = String::from_utf8_lossy(&sec_res.body);
        assert!(
            !sec_body.contains("sec_metric") && !sec_body.contains("99"),
            "denied collection m_secret must never leak into PromQL results: {sec_body}"
        );
    }

    #[test]
    fn issue_3286_reader_role_and_remote_write_iam_enforcement() {
        let (server, store, admin_key) = server_with_metrics_and_auth(
            crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac,
        );
        assert_eq!(
            server
                .route(remote_write_request(
                    "m",
                    &admin_key,
                    Some("A"),
                    "up",
                    101.0,
                    1_700_000_060_000,
                ))
                .status,
            204
        );
        assert_eq!(
            server
                .route(remote_write_request(
                    "m",
                    &admin_key,
                    Some("B"),
                    "up",
                    202.0,
                    1_700_000_060_000,
                ))
                .status,
            204
        );

        // Tenant-scoped Read user in A: GET & POST PromQL succeed for A only; B denied; write denied.
        store
            .create_user_in_tenant(Some("A"), "alice", "pw", Role::Read)
            .expect("alice");
        let alice_key = store
            .create_api_key_in_tenant(Some("A"), "alice", "read", Role::Read)
            .expect("key")
            .key;

        let get_a = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &alice_key,
            None,
            BTreeMap::from([("query".to_string(), "up".to_string())]),
            Vec::new(),
        ));
        assert_eq!(get_a.status, 200);
        for path in ["/api/v1/labels", "/prometheus/api/v1/label/job/values"] {
            let res = server.route(promql_request(
                "GET",
                path,
                &alice_key,
                Some("B"),
                BTreeMap::new(),
                Vec::new(),
            ));
            assert_eq!(res.status, 403, "{path}");
        }
        let body_a = String::from_utf8_lossy(&get_a.body);
        assert!(
            body_a.contains("\"101\"") && !body_a.contains("\"202\""),
            "{body_a}"
        );

        // Form POST /api/v1/query and /api/v1/query_range must work for Role::Read callers.
        let post_a = server.route(promql_request(
            "POST",
            "/api/v1/query",
            &alice_key,
            None,
            BTreeMap::new(),
            b"query=up".to_vec(),
        ));
        assert_eq!(
            post_a.status, 200,
            "POST /api/v1/query must work for Role::Read"
        );
        let post_range = server.route(promql_request(
            "POST",
            "/api/v1/query_range",
            &alice_key,
            None,
            BTreeMap::new(),
            b"query=up&start=1700000000&end=1700000120&step=60".to_vec(),
        ));
        assert_eq!(
            post_range.status, 200,
            "POST /api/v1/query_range must work for Role::Read"
        );

        // Tenant A credential trying to read tenant B is rejected (403).
        let cross_b = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &alice_key,
            Some("B"),
            BTreeMap::from([("query".to_string(), "up".to_string())]),
            Vec::new(),
        ));
        assert_eq!(cross_b.status, 403);

        // Read role cannot remote_write via HTTP (401) or direct handler (403).
        let write_http = server.route(remote_write_request(
            "m",
            &alice_key,
            Some("A"),
            "up",
            303.0,
            1_700_000_120_000,
        ));
        assert!(write_http.status == 401 || write_http.status == 403);
        let direct_write = server.handle_prometheus_remote_write(
            &BTreeMap::from([("collection".to_string(), "m".to_string())]),
            &BTreeMap::from([
                ("authorization".to_string(), format!("Bearer {alice_key}")),
                ("content-encoding".to_string(), "snappy".to_string()),
                (
                    "content-type".to_string(),
                    "application/x-protobuf".to_string(),
                ),
                (
                    "x-prometheus-remote-write-version".to_string(),
                    "0.1.0".to_string(),
                ),
            ]),
            remote_write_payload("up", 303.0, 1_700_000_120_000),
        );
        assert_eq!(direct_write.status, 403);

        // Write role with explicit IAM deny on insert MUST get 403 on remote_write.
        store
            .create_user_in_tenant(Some("A"), "blocked_writer", "pw", Role::Write)
            .expect("blocked_writer");
        let blocked_key = store
            .create_api_key_in_tenant(Some("A"), "blocked_writer", "w", Role::Write)
            .expect("key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{
                        "id":"deny-insert-m",
                        "version":1,
                        "statements":[
                            {"effect":"deny","actions":["insert"],"resources":["table:m"]}
                        ]
                    }"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::scoped(
                    "A",
                    "blocked_writer",
                )),
                "deny-insert-m",
            )
            .expect("attach");
        let denied_write = server.route(remote_write_request(
            "m",
            &blocked_key,
            Some("A"),
            "up",
            404.0,
            1_700_000_180_000,
        ));
        assert_eq!(
            denied_write.status, 403,
            "IAM deny insert on table:m must block remote_write"
        );

        // Platform cross-tenant reader with metrics:cross-tenant + select reads A and B separately.
        store
            .create_user_in_tenant(None, "cross_reader", "pw", Role::Read)
            .expect("cross_reader");
        let cross_key = store
            .create_api_key_in_tenant(None, "cross_reader", "r", Role::Read)
            .expect("key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{
                        "id":"allow-cross-metrics-read",
                        "version":1,
                        "statements":[
                            {"effect":"allow","actions":["metrics:cross-tenant","select"],"resources":["metrics:*"]}
                        ]
                    }"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(
                    "cross_reader",
                )),
                "allow-cross-metrics-read",
            )
            .expect("attach");

        let cross_a = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &cross_key,
            Some("A"),
            BTreeMap::from([("query".to_string(), "up".to_string())]),
            Vec::new(),
        ));
        assert_eq!(cross_a.status, 200);
        let cross_a_body = String::from_utf8_lossy(&cross_a.body);
        assert!(cross_a_body.contains("\"101\"") && !cross_a_body.contains("\"202\""));

        let cross_b = server.route(promql_request(
            "GET",
            "/api/v1/query",
            &cross_key,
            Some("B"),
            BTreeMap::from([("query".to_string(), "up".to_string())]),
            Vec::new(),
        ));
        assert_eq!(cross_b.status, 200);
        let cross_b_body = String::from_utf8_lossy(&cross_b.body);
        assert!(cross_b_body.contains("\"202\"") && !cross_b_body.contains("\"101\""));
    }
}
