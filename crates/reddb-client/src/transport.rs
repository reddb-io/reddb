use async_trait::async_trait;
use reddb_wire::ConnectionTarget;
use tokio::sync::Mutex;

use crate::bookmark_routing::{QueryOptions, ReadConsistency};
use crate::error::{ClientError, ErrorCode, Result};
use crate::params::Value;
use crate::redwire::{Auth, ConnectOptions, RedWireClient};
use crate::types::{BulkInsertResult, InsertResult, JsonValue, KvWatchEvent, QueryResult};

pub(crate) type DynTransport = Box<dyn Transport>;

#[async_trait]
pub(crate) trait Transport: std::fmt::Debug + Send + Sync {
    fn name(&self) -> &'static str;

    async fn topology(
        &self,
        _protocol: &str,
    ) -> Result<Option<crate::topology::ClusterMembership>> {
        Ok(None)
    }

    async fn cluster_topology_json(&self) -> Result<Option<serde_json::Value>> {
        Ok(None)
    }

    async fn query_envelope_or_moved(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<std::result::Result<serde_json::Value, reddb_wire::MovedRedirect>> {
        self.query_json(sql, params, None).await.map(Ok)
    }

    async fn query_for_key(
        &self,
        _collection: &str,
        _shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        if params.is_empty() {
            self.query(sql).await
        } else {
            self.query_with(sql, params).await
        }
    }

    async fn query_for_key_json(
        &self,
        _collection: &str,
        _shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> Result<serde_json::Value> {
        self.query_json(sql, params, None).await
    }

    fn connection_mode(&self) -> crate::ConnectionMode {
        crate::ConnectionMode::ReadWrite
    }

    fn effective_routing_mode(&self) -> Option<crate::RoutingMode> {
        None
    }

    async fn query(&self, sql: &str) -> Result<QueryResult>;

    async fn health_json(&self) -> Result<serde_json::Value> {
        Err(ClientError::feature_disabled("health_json"))
    }

    async fn query_with_options(&self, sql: &str, options: QueryOptions) -> Result<QueryResult> {
        self.query_with_params_and_options(sql, &[], options).await
    }

    async fn query_with_params_and_options(
        &self,
        sql: &str,
        params: &[Value],
        options: QueryOptions,
    ) -> Result<QueryResult> {
        if matches!(options.consistency, ReadConsistency::Local) {
            return if params.is_empty() {
                self.query(sql).await
            } else {
                self.query_with(sql, params).await
            };
        }
        Err(consistency_unsupported(self.name(), &options.consistency))
    }

    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult>;

    /// Preserve the server envelope for language bindings with richer value types.
    async fn query_json(
        &self,
        _sql: &str,
        _params: &[Value],
        _options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        Err(ClientError::feature_disabled("query_json"))
    }

    async fn bulk_insert_json(
        &self,
        _collection: &str,
        _rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        Err(ClientError::feature_disabled("bulk_insert_json"))
    }

    async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult>;

    async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult>;

    async fn delete(&self, collection: &str, rid: &str) -> Result<u64>;

    async fn watch_kv(
        &self,
        collection: &str,
        key: &str,
        from_lsn: Option<u64>,
    ) -> Result<Vec<KvWatchEvent>> {
        let _ = (collection, key, from_lsn);
        Err(ClientError::feature_disabled(&format!(
            "kv.watch {}",
            self.name()
        )))
    }

    async fn close(&self) -> Result<()>;
}

pub(crate) async fn connect(target: ConnectionTarget) -> Result<DynTransport> {
    match target {
        ConnectionTarget::Memory | ConnectionTarget::Temporary => {
            #[cfg(feature = "embedded")]
            {
                let client = if target == ConnectionTarget::Memory {
                    crate::embedded::EmbeddedClient::in_memory()
                } else {
                    crate::embedded::EmbeddedClient::temporary()
                }?;
                Ok(embedded(client))
            }
            #[cfg(not(feature = "embedded"))]
            {
                Err(ClientError::feature_disabled("embedded"))
            }
        }
        ConnectionTarget::File { path } => {
            #[cfg(feature = "embedded")]
            {
                Ok(embedded(crate::embedded::EmbeddedClient::open(path)?))
            }
            #[cfg(not(feature = "embedded"))]
            {
                let _ = path;
                Err(ClientError::feature_disabled("embedded"))
            }
        }
        ConnectionTarget::Grpc { endpoint } => {
            #[cfg(feature = "grpc")]
            {
                Ok(grpc(crate::grpc::GrpcClient::connect(endpoint).await?))
            }
            #[cfg(not(feature = "grpc"))]
            {
                let _ = endpoint;
                Err(ClientError::feature_disabled("grpc"))
            }
        }
        ConnectionTarget::GrpcCluster {
            primary,
            replicas,
            force_primary,
        } => {
            #[cfg(feature = "grpc")]
            {
                Ok(grpc(
                    crate::grpc::GrpcClient::connect_cluster(primary, replicas, force_primary)
                        .await?,
                ))
            }
            #[cfg(not(feature = "grpc"))]
            {
                let _ = (primary, replicas, force_primary);
                Err(ClientError::feature_disabled("grpc"))
            }
        }
        ConnectionTarget::Http { base_url } => {
            #[cfg(feature = "http")]
            {
                let options = crate::http::HttpOptions::new(base_url);
                Ok(http(crate::http::HttpClient::connect(options).await?))
            }
            #[cfg(not(feature = "http"))]
            {
                let _ = base_url;
                Err(ClientError::feature_disabled("http"))
            }
        }
        ConnectionTarget::RedWire { host, port, tls } => {
            let options = ConnectOptions::new(host, port).with_auth(Auth::Anonymous);
            #[cfg(feature = "redwire-tls")]
            let options = if tls {
                options.with_tls(crate::redwire::TlsConfig::new())
            } else {
                options
            };
            #[cfg(not(feature = "redwire-tls"))]
            if tls {
                return Err(ClientError::feature_disabled("redwire-tls"));
            }
            Ok(redwire(RedWireClient::connect(options).await?))
        }
        ConnectionTarget::WsNative { .. } => {
            Err(ClientError::feature_disabled("redwire-websocket"))
        }
    }
}

#[cfg(feature = "embedded")]
pub(crate) fn embedded(client: crate::embedded::EmbeddedClient) -> DynTransport {
    Box::new(EmbeddedAdapter(client))
}

#[cfg(feature = "grpc")]
pub(crate) fn grpc(client: crate::grpc::GrpcClient) -> DynTransport {
    Box::new(GrpcAdapter(client))
}

#[cfg(feature = "http")]
pub(crate) fn http(client: crate::http::HttpClient) -> DynTransport {
    Box::new(HttpAdapter(client))
}

pub(crate) fn redwire(client: RedWireClient) -> DynTransport {
    Box::new(RedWireAdapter(Mutex::new(Some(client))))
}

#[cfg(feature = "embedded")]
#[derive(Debug)]
struct EmbeddedAdapter(crate::embedded::EmbeddedClient);

#[cfg(feature = "embedded")]
#[async_trait]
impl Transport for EmbeddedAdapter {
    fn name(&self) -> &'static str {
        "embedded"
    }

    async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.0.query(sql)
    }

    async fn query_with_params_and_options(
        &self,
        sql: &str,
        params: &[Value],
        options: QueryOptions,
    ) -> Result<QueryResult> {
        match options.consistency {
            ReadConsistency::Causal { .. } => {
                Err(consistency_unsupported(self.name(), &options.consistency))
            }
            ReadConsistency::Strong
            | ReadConsistency::BoundedStaleness { .. }
            | ReadConsistency::Local => {
                if params.is_empty() {
                    self.query(sql).await
                } else {
                    self.query_with(sql, params).await
                }
            }
        }
    }

    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.0.query_with(sql, params)
    }

    async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        self.0.insert(collection, payload)
    }

    async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        self.0.bulk_insert(collection, payloads)
    }

    async fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        self.0.delete(collection, rid)
    }

    async fn close(&self) -> Result<()> {
        self.0.close()
    }
}

#[cfg(feature = "grpc")]
#[derive(Debug)]
struct GrpcAdapter(crate::grpc::GrpcClient);

#[cfg(feature = "grpc")]
#[async_trait]
impl Transport for GrpcAdapter {
    async fn health_json(&self) -> Result<serde_json::Value> {
        self.0.health_json().await
    }
    async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        self.0.bulk_insert_json(collection, rows).await
    }
    async fn query_json(
        &self,
        sql: &str,
        params: &[Value],
        options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        self.0.query_json_with_options(sql, params, options).await
    }
    async fn topology(&self, protocol: &str) -> Result<Option<crate::topology::ClusterMembership>> {
        self.0.topology_for_transport(protocol).await
    }
    fn name(&self) -> &'static str {
        "grpc"
    }

    async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.0.query(sql).await
    }

    async fn query_with_options(&self, sql: &str, options: QueryOptions) -> Result<QueryResult> {
        self.0.query_with_options(sql, options).await
    }

    async fn query_with_params_and_options(
        &self,
        sql: &str,
        params: &[Value],
        options: QueryOptions,
    ) -> Result<QueryResult> {
        self.0
            .query_with_params_and_options(sql, params, options)
            .await
    }

    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.0.query_with(sql, params).await
    }

    async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        self.0.insert(collection, payload).await
    }

    async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        self.0.bulk_insert(collection, payloads).await
    }

    async fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        self.0.delete(collection, rid).await
    }

    async fn close(&self) -> Result<()> {
        self.0.close().await
    }
}

#[cfg(feature = "http")]
#[derive(Debug)]
struct HttpAdapter(crate::http::HttpClient);

#[cfg(feature = "http")]
#[async_trait]
impl Transport for HttpAdapter {
    async fn health_json(&self) -> Result<serde_json::Value> {
        self.0.health().await
    }
    async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        self.0.bulk_insert_json(collection, rows).await
    }
    async fn query_json(
        &self,
        sql: &str,
        params: &[Value],
        options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        if let Some(options) = options {
            if !matches!(options.consistency, ReadConsistency::Local) {
                return Err(consistency_unsupported(self.name(), &options.consistency));
            }
        }
        self.0.query_json(sql, params).await
    }
    async fn topology(&self, protocol: &str) -> Result<Option<crate::topology::ClusterMembership>> {
        let text = self
            .0
            .get_text(&format!("/v1/topology?transport={protocol}"))
            .await?;
        let value = serde_json::from_str(&text)
            .map_err(|error| ClientError::new(ErrorCode::Protocol, error.to_string()))?;
        Ok(reddb_wire::routing::topology_from_json(&value)
            .map(|topology| crate::topology::TopologyConsumer::consume(topology, None)))
    }
    async fn cluster_topology_json(&self) -> Result<Option<serde_json::Value>> {
        self.0.cluster_topology_json().await
    }
    fn name(&self) -> &'static str {
        "http"
    }

    async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.0.query(sql).await
    }

    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.0.query_with(sql, params).await
    }

    async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        self.0.insert(collection, payload).await
    }

    async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        self.0.bulk_insert(collection, payloads).await
    }

    async fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        self.0.delete(collection, rid).await
    }

    async fn watch_kv(
        &self,
        collection: &str,
        key: &str,
        from_lsn: Option<u64>,
    ) -> Result<Vec<KvWatchEvent>> {
        self.0.watch_kv(collection, key, from_lsn, None).await
    }

    async fn close(&self) -> Result<()> {
        self.0.close().await
    }
}

#[derive(Debug)]
struct RedWireAdapter(Mutex<Option<RedWireClient>>);

#[async_trait]
impl Transport for RedWireAdapter {
    async fn health_json(&self) -> Result<serde_json::Value> {
        redwire_client(&mut *self.0.lock().await)?.ping().await?;
        Ok(serde_json::json!({"healthy": true, "state": "connected"}))
    }
    async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        redwire_client(&mut *self.0.lock().await)?
            .bulk_insert(collection, rows.to_vec())
            .await
    }
    async fn query_json(
        &self,
        sql: &str,
        params: &[Value],
        options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        if let Some(options) = options {
            if !matches!(options.consistency, ReadConsistency::Local) {
                return Err(consistency_unsupported(self.name(), &options.consistency));
            }
        }
        redwire_client(&mut *self.0.lock().await)?
            .query_envelope_json(sql, params)
            .await
    }
    async fn topology(&self, protocol: &str) -> Result<Option<crate::topology::ClusterMembership>> {
        redwire_client(&mut *self.0.lock().await)?
            .topology(protocol)
            .await
    }
    async fn query_envelope_or_moved(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<std::result::Result<serde_json::Value, reddb_wire::MovedRedirect>> {
        redwire_client(&mut *self.0.lock().await)?
            .query_with_options_or_moved(sql, params, None)
            .await
    }
    fn name(&self) -> &'static str {
        "redwire"
    }

    async fn query(&self, sql: &str) -> Result<QueryResult> {
        redwire_client(&mut *self.0.lock().await)?.query(sql).await
    }

    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        redwire_client(&mut *self.0.lock().await)?
            .query_with(sql, params)
            .await
    }

    async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        let result = redwire_client(&mut *self.0.lock().await)?
            .bulk_insert(collection, vec![json_value_to_serde(payload)])
            .await?;
        let rid = result.rids.into_iter().next();
        let id = result.ids.into_iter().next();
        Ok(InsertResult {
            affected: result.affected,
            rid,
            id,
        })
    }

    async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        let payloads = payloads.iter().map(json_value_to_serde).collect();
        redwire_client(&mut *self.0.lock().await)?
            .bulk_insert(collection, payloads)
            .await
    }

    async fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        redwire_client(&mut *self.0.lock().await)?
            .delete(collection, rid)
            .await
    }

    async fn close(&self) -> Result<()> {
        if let Some(client) = self.0.lock().await.take() {
            client.close().await?;
        }
        Ok(())
    }
}

fn redwire_client(client: &mut Option<RedWireClient>) -> Result<&mut RedWireClient> {
    client
        .as_mut()
        .ok_or_else(|| ClientError::new(ErrorCode::Network, "RedWire connection is closed"))
}

pub(crate) fn consistency_unsupported(
    transport: &str,
    consistency: &ReadConsistency,
) -> ClientError {
    ClientError::new(
        ErrorCode::ConsistencyUnsupported,
        format!(
            "the {transport} transport cannot enforce {consistency:?} read consistency; use gRPC cluster routing or request local consistency"
        ),
    )
}

fn json_value_to_serde(value: &JsonValue) -> serde_json::Value {
    match value {
        JsonValue::Null => serde_json::Value::Null,
        JsonValue::Bool(value) => serde_json::Value::Bool(*value),
        JsonValue::Number(value) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        JsonValue::String(value) => serde_json::Value::String(value.clone()),
        JsonValue::Array(values) => {
            serde_json::Value::Array(values.iter().map(json_value_to_serde).collect())
        }
        JsonValue::Object(entries) => serde_json::Value::Object(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), json_value_to_serde(value)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::bookmark_routing::{BookmarkTarget, CausalReadOptions};

    #[derive(Debug, Default)]
    struct LocalOnlyTransport {
        queried: AtomicBool,
    }

    #[async_trait]
    impl Transport for LocalOnlyTransport {
        fn name(&self) -> &'static str {
            "local-only-test"
        }

        async fn query(&self, sql: &str) -> Result<QueryResult> {
            self.queried.store(true, Ordering::Release);
            Ok(QueryResult {
                statement: sql.to_owned(),
                affected: 0,
                columns: Vec::new(),
                rows: Vec::new(),
                notice: None,
            })
        }

        async fn query_with(&self, _sql: &str, _params: &[Value]) -> Result<QueryResult> {
            unreachable!("not used by the consistency contract")
        }

        async fn insert(&self, _collection: &str, _payload: &JsonValue) -> Result<InsertResult> {
            unreachable!("not used by the consistency contract")
        }

        async fn bulk_insert(
            &self,
            _collection: &str,
            _payloads: &[JsonValue],
        ) -> Result<BulkInsertResult> {
            unreachable!("not used by the consistency contract")
        }

        async fn delete(&self, _collection: &str, _rid: &str) -> Result<u64> {
            unreachable!("not used by the consistency contract")
        }

        async fn close(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn local_only_transport_executes_local_reads() {
        let transport = LocalOnlyTransport::default();
        let result = transport
            .query_with_options("SELECT 1", QueryOptions::local())
            .await
            .expect("local consistency is supported");
        assert_eq!(result.statement, "SELECT 1");
        assert!(transport.queried.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn local_only_transport_rejects_unenforceable_consistency() {
        let cases = [
            QueryOptions::strong(),
            QueryOptions::bounded_staleness(Duration::from_millis(50)),
            QueryOptions::causal(
                BookmarkTarget::new(1, 10),
                CausalReadOptions::with_deadline(Duration::from_millis(10)),
            ),
        ];

        for options in cases {
            let transport = LocalOnlyTransport::default();
            let error = transport
                .query_with_options("SELECT 1", options)
                .await
                .expect_err("unsupported consistency must fail closed");
            assert_eq!(error.code, ErrorCode::ConsistencyUnsupported);
            assert!(!transport.queried.load(Ordering::Acquire));
        }
    }
}
