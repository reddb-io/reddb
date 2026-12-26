use std::error::Error;

use reddb_wire::auth::{bearer_authorization_value, login_payload_json, AUTHORIZATION_HEADER};
use tonic::transport::Channel;
use tonic::Request;

use crate::red_db_client::RedDbClient;
use crate::{
    BulkEntityReply, CausalQueryReply, CausalQueryRequest, DeleteEntityRequest, Empty, EntityReply,
    HealthReply, JsonBulkCreateRequest, JsonCreateRequest, JsonPayloadRequest, MutationField,
    OperationReply, PayloadReply, QueryReply, QueryRequest, QueryValue, ScanReply, ScanRequest,
    StatsReply, TopologyRequest, TypedCreateRowRequest,
};

/// Largest gRPC message that RedDB's servers and clients accept, and that a
/// server sends. Bulk inserts ride on this, so it is generous, but it is no
/// longer 256 MiB: that let one request pin a quarter gigabyte of decoded
/// protobuf per stream before any handler ran. Override with
/// `REDDB_GRPC_MAX_MESSAGE_BYTES`; a malformed value keeps the default.
pub fn max_message_bytes() -> usize {
    const DEFAULT: usize = 32 * 1024 * 1024;
    std::env::var("REDDB_GRPC_MAX_MESSAGE_BYTES")
        .ok()
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT)
}

/// Thin authenticated client over the generated tonic stub.
#[derive(Clone)]
pub struct RedDBClient {
    inner: RedDbClient<Channel>,
    token: Option<String>,
    pub addr: String,
}

impl RedDBClient {
    pub async fn connect(addr: &str, token: Option<String>) -> Result<Self, Box<dyn Error>> {
        let endpoint = reddb_wire::grpc_endpoint(addr)?;
        if endpoint.contains('?') {
            return Err("a server address takes no options after `?` here".into());
        }
        if endpoint.starts_with("https://") {
            // The transport of this client is built without TLS.
            return Err("this client can't open an encrypted gRPC connection".into());
        }
        let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
            .tcp_nodelay(true)
            .connect()
            .await?;
        Ok(Self::from_channel(endpoint, token, channel))
    }

    /// Build on a caller-configured channel without enabling TLS in the
    /// generated-protocol crate's otherwise transport-neutral feature set.
    pub fn from_channel(addr: String, token: Option<String>, channel: Channel) -> Self {
        Self {
            // The library's own limit is 4 MiB, less than a server sends.
            inner: RedDbClient::new(channel).max_decoding_message_size(max_message_bytes()),
            token,
            addr,
        }
    }

    fn auth_request<T>(&self, inner: T) -> Request<T> {
        let mut request = Request::new(inner);
        if let Some(token) = &self.token {
            if let Ok(value) = bearer_authorization_value(token).parse() {
                request.metadata_mut().insert(AUTHORIZATION_HEADER, value);
            }
        }
        request
    }

    /// Update the bearer token, for example after a successful login.
    pub fn set_token(&mut self, token: String) {
        self.token = Some(token);
    }

    pub async fn health_status(&mut self) -> Result<HealthReply, Box<dyn Error>> {
        let request = self.auth_request(Empty {});
        Ok(self.inner.health(request).await?.into_inner())
    }

    pub async fn query_reply(&mut self, sql: &str) -> Result<QueryReply, Box<dyn Error>> {
        self.query_reply_with_params(sql, Vec::new()).await
    }

    pub async fn query_reply_with_params(
        &mut self,
        sql: &str,
        params: Vec<QueryValue>,
    ) -> Result<QueryReply, Box<dyn Error>> {
        let request = self.auth_request(QueryRequest {
            query: sql.to_string(),
            entity_types: vec![],
            capabilities: vec![],
            params,
        });
        Ok(self.inner.query(request).await?.into_inner())
    }

    pub async fn query_causal_reply(
        &mut self,
        sql: &str,
        params: Vec<QueryValue>,
        bookmark: reddb_wire::replication::CausalBookmark,
        wait_timeout: std::time::Duration,
    ) -> Result<CausalQueryReply, tonic::Status> {
        let request = self.auth_request(CausalQueryRequest {
            query: Some(QueryRequest {
                query: sql.to_string(),
                entity_types: vec![],
                capabilities: vec![],
                params,
            }),
            bookmark: bookmark.encode(),
            wait_timeout_ms: u64::try_from(wait_timeout.as_millis()).unwrap_or(u64::MAX),
        });
        Ok(self.inner.query_causal(request).await?.into_inner())
    }

    pub async fn query(&mut self, sql: &str) -> Result<String, Box<dyn Error>> {
        Ok(self.query_reply(sql).await?.result_json)
    }

    pub async fn collections(&mut self) -> Result<Vec<String>, Box<dyn Error>> {
        let request = self.auth_request(Empty {});
        Ok(self
            .inner
            .collections(request)
            .await?
            .into_inner()
            .collections)
    }

    pub async fn scan(
        &mut self,
        collection: &str,
        limit: u64,
    ) -> Result<ScanReply, Box<dyn Error>> {
        let request = self.auth_request(ScanRequest {
            collection: collection.to_string(),
            offset: 0,
            limit,
        });
        Ok(self.inner.scan(request).await?.into_inner())
    }

    pub async fn stats(&mut self) -> Result<StatsReply, Box<dyn Error>> {
        let request = self.auth_request(Empty {});
        Ok(self.inner.stats(request).await?.into_inner())
    }

    pub async fn create_row_entity(
        &mut self,
        collection: &str,
        json: &str,
    ) -> Result<EntityReply, Box<dyn Error>> {
        let request = self.auth_request(JsonCreateRequest {
            collection: collection.to_string(),
            payload_json: json.to_string(),
        });
        Ok(self.inner.create_row(request).await?.into_inner())
    }

    pub async fn create_row_typed(
        &mut self,
        collection: &str,
        fields: Vec<MutationField>,
    ) -> Result<EntityReply, Box<dyn Error>> {
        let request = self.auth_request(TypedCreateRowRequest {
            collection: collection.to_string(),
            fields,
        });
        Ok(self.inner.create_row_typed(request).await?.into_inner())
    }

    pub async fn bulk_create_rows(
        &mut self,
        collection: &str,
        payload_json: Vec<String>,
    ) -> Result<BulkEntityReply, Box<dyn Error>> {
        let request = self.auth_request(JsonBulkCreateRequest {
            collection: collection.to_string(),
            payload_json,
        });
        Ok(self.inner.bulk_create_rows(request).await?.into_inner())
    }

    pub async fn explain(&mut self, sql: &str) -> Result<String, Box<dyn Error>> {
        let request = self.auth_request(QueryRequest {
            query: sql.to_string(),
            entity_types: vec![],
            capabilities: vec![],
            params: vec![],
        });
        Ok(self
            .inner
            .explain_query(request)
            .await?
            .into_inner()
            .payload)
    }

    pub async fn login(
        &mut self,
        username: &str,
        password: &str,
    ) -> Result<String, Box<dyn Error>> {
        let request = self.auth_request(JsonPayloadRequest {
            payload_json: login_payload_json(username, password),
        });
        let reply: PayloadReply = self.inner.auth_login(request).await?.into_inner();
        Ok(reply.payload)
    }

    pub async fn replication_status(&mut self) -> Result<String, Box<dyn Error>> {
        let request = self.auth_request(Empty {});
        Ok(self
            .inner
            .replication_status(request)
            .await?
            .into_inner()
            .payload)
    }

    /// Fetch the canonical topology envelope bytes.
    pub async fn topology(&mut self) -> Result<Vec<u8>, Box<dyn Error>> {
        let request = self.auth_request(TopologyRequest {});
        Ok(self
            .inner
            .topology(request)
            .await?
            .into_inner()
            .topology_bytes)
    }

    pub async fn topology_for_transport(
        &mut self,
        protocol: &str,
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let mut request = self.auth_request(TopologyRequest {});
        request.metadata_mut().insert(
            reddb_wire::routing::TOPOLOGY_TRANSPORT_METADATA_KEY,
            protocol.parse()?,
        );
        Ok(self
            .inner
            .topology(request)
            .await?
            .into_inner()
            .topology_bytes)
    }

    pub async fn delete_entity(
        &mut self,
        collection: &str,
        id: u64,
    ) -> Result<OperationReply, Box<dyn Error>> {
        let request = self.auth_request(DeleteEntityRequest {
            collection: collection.to_string(),
            id,
        });
        Ok(self.inner.delete_entity(request).await?.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::RedDBClient;
    use std::future::Future;

    #[test]
    fn an_address_that_asks_for_encryption_is_refused_before_connecting() {
        for address in [
            "https://localhost:1",
            "HTTPS://localhost:1",
            "grpcs://localhost:1",
            "reds://localhost:1",
            "grpc://localhost:1?tls=true",
            "localhost:1?tls=true",
        ] {
            // Nothing polls a socket here, so it can't have connected.
            let mut connect = Box::pin(RedDBClient::connect(address, Some("token".into())));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            let std::task::Poll::Ready(result) = connect.as_mut().poll(&mut context) else {
                panic!("{address}: tries to connect");
            };
            assert!(result.is_err(), "{address}");
        }
    }
}
