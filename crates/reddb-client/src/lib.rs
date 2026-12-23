//! Official Rust client for [RedDB](https://github.com/reddb-io/reddb).
//!
//! One connection-string API. Pick your backend at runtime:
//!
//! ```no_run
//! use reddb_client::{Reddb, JsonValue};
//!
//! # async fn run() -> reddb_client::Result<()> {
//! // Embedded: opens the engine in-process, no network.
//! let db = Reddb::connect("memory://").await?;
//! db.insert("users", &JsonValue::object([("name", JsonValue::string("Alice"))])).await?;
//! let result = db.query("SELECT * FROM users").await?;
//! println!("{} rows", result.rows.len());
//! db.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! Accepted URIs:
//!
//! | URI                       | Backend                              | Status |
//! |---------------------------|--------------------------------------|--------|
//! | `memory://`               | Ephemeral in-memory                  | ✅    |
//! | `file:///abs/path`        | Embedded engine on disk              | ✅    |
//! | `grpc://host:port`        | Remote tonic client                  | ✅    |
//! | `red://host:port`         | Remote RedWire client (default port 5050) | ✅    |
//! | `http://host:port`        | REST client                          | ✅    |
//!
//! ## Cargo features
//!
//! - `embedded` (default) — pulls the entire RedDB engine in-process.
//! - `grpc` — opt-in remote client over tonic. The thin connector and
//!   generated replies live in `reddb-grpc-proto` and do not pull in the engine.
//! - `http` — REST client.
//! - `redwire` — RedWire native TCP client (no engine dep).
//!
//! ## Internal connector
//!
//! The crate also hosts the REPL used by the `red` and `red_client`
//! binaries via the [`connector`] module. The connector itself lives
//! in `reddb-grpc-proto` and is re-exported at the crate root as
//! [`RedDBClient`] and [`repl`] for back-compat with the previous
//! `reddb-client-internal` crate.

#![allow(clippy::unwrap_used)]
// Legacy allow for the cast_possible_truncation ratchet (PRD #1252):
// pre-existing truncating `as` casts (e.g. f64→u64 narrowing). The lint bites
// on new/changed code; remove once those casts become checked conversions.
#![allow(clippy::cast_possible_truncation)]
#![deny(unsafe_code)]
#![warn(missing_debug_implementations)]

pub mod bookmark_routing;
pub mod cluster_client;
pub mod cluster_redwire_client;
pub mod connect;
pub mod connector;
pub mod error;
pub mod params;
mod remote_routing;
pub mod routing_cache;
pub mod topology;
mod transport;
pub mod types;

#[cfg(feature = "embedded")]
pub mod embedded;

#[cfg(feature = "grpc")]
pub mod grpc;

pub mod router;

pub mod redwire;
pub mod row_format;

#[cfg(feature = "http")]
pub mod http;

pub use error::{ClientError, ErrorCode, Result};
pub use params::{IntoParams, IntoValue, Value};
pub use row_format::{format_query_result, RowFormat};
pub use types::{
    BulkInsertResult, DeleteResult, DocumentItem, ExistsResult, InsertResult, JsonValue, KvItem,
    KvWatchEvent, ListOptions, ListResult, QueryResult, Row, ValueOut,
};

// Back-compat re-exports for the previous `reddb-client-internal`
// crate. Workspace consumers (`reddb-server::rpc_stdio`, the `red`
// bin's REPL launcher, the `red_client` bin) import these paths
// directly.
pub use bookmark_routing::{CausalFallback, CausalReadOptions, QueryOptions, ReadConsistency};
pub use cluster_client::ClusterHttpClient;
pub use cluster_redwire_client::ClusterRedWireClient;
pub use connector::{
    repl, BulkCreateStatus, CreatedEntity, HealthStatus, OperationStatus, QueryResponse,
    RedDBClient,
};
pub use remote_routing::{ClientConnectOptions, ConnectionMode, RoutingMode};

/// Top-level client handle. Use [`Reddb::connect`] to get one.
pub struct Reddb {
    transport: Option<transport::DynTransport>,
    unavailable: Option<&'static str>,
}

impl std::fmt::Debug for Reddb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reddb")
            .field("transport", &self.transport)
            .field("unavailable", &self.unavailable)
            .finish()
    }
}

impl Reddb {
    /// Open a connection. The backend is selected from the URI scheme.
    ///
    /// Supports unified routing and mode query parameters (`B-118c`):
    /// - `mode=read-only|read-write`
    /// - `routing=auto|direct|single-endpoint`
    /// - `maxLagMs=<n>`
    /// - `allowPrimaryFallback=false|true` (defaults to `false` when `mode=read-only`)
    pub async fn connect(uri: &str) -> Result<Self> {
        Ok(Self::from_transport(remote_routing::connect(uri).await?))
    }

    /// Open a connection with explicit [`ClientConnectOptions`] overriding any
    /// matching URI query parameters.
    pub async fn connect_with_options(uri: &str, options: ClientConnectOptions) -> Result<Self> {
        Ok(Self::from_transport(
            remote_routing::connect_with_options(uri, Some(options)).await?,
        ))
    }

    /// Connection read/write mode configured for this handle.
    pub fn connection_mode(&self) -> ConnectionMode {
        self.transport
            .as_deref()
            .map(|t| t.connection_mode())
            .unwrap_or(ConnectionMode::ReadWrite)
    }

    /// Effective routing mode after initial topology probing (for remote
    /// connections; `None` for embedded connections).
    pub fn effective_routing_mode(&self) -> Option<RoutingMode> {
        self.transport
            .as_deref()
            .and_then(|t| t.effective_routing_mode())
    }

    /// Execute a single-key query using 1-hop owner routing (or
    /// `hot_mirror_replicas` when `mode=read-only`) on sharded clusters,
    /// handling `0x31` `MovedRedirect` invalidation + bounded read retry while
    /// never auto-retrying ambiguous writes.
    pub async fn query_for_key<P: IntoParams>(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        params: P,
    ) -> Result<QueryResult> {
        if sql.trim().is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "query SQL must not be empty",
            ));
        }
        let values = params.into_params();
        self.transport()?
            .query_for_key(collection, shard_key, sql, &values)
            .await
    }

    /// Server JSON envelope variant of [`Self::query_for_key`] for language bindings.
    pub async fn query_for_key_json(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> Result<serde_json::Value> {
        if sql.trim().is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "query SQL must not be empty",
            ));
        }
        self.transport()?
            .query_for_key_json(collection, shard_key, sql, params)
            .await
    }

    fn from_transport(transport: transport::DynTransport) -> Self {
        Self {
            transport: Some(transport),
            unavailable: None,
        }
    }

    fn transport(&self) -> Result<&dyn transport::Transport> {
        self.transport
            .as_deref()
            .ok_or_else(|| ClientError::feature_disabled(self.unavailable.unwrap_or("transport")))
    }

    #[cfg(feature = "embedded")]
    #[allow(non_snake_case)]
    pub fn Embedded(client: embedded::EmbeddedClient) -> Self {
        Self::from_transport(transport::embedded(client))
    }

    #[cfg(feature = "grpc")]
    #[allow(non_snake_case)]
    pub fn Grpc(client: grpc::GrpcClient) -> Self {
        Self::from_transport(transport::grpc(client))
    }

    #[cfg(feature = "http")]
    #[allow(non_snake_case)]
    pub fn Http(client: http::HttpClient) -> Self {
        Self::from_transport(transport::http(client))
    }

    #[allow(non_snake_case)]
    pub fn Unavailable(name: &'static str) -> Self {
        Self {
            transport: None,
            unavailable: Some(name),
        }
    }

    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        // Spec §3.1: empty SQL is a caller bug; reject locally before the
        // request is sent so every transport (embedded, gRPC, HTTP) maps it to
        // the same `INVALID_ARGUMENT` code.
        if sql.trim().is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "query SQL must not be empty",
            ));
        }
        self.transport()?.query(sql).await
    }

    /// Health reply from the current primary, preserving protocol metadata for bindings.
    pub async fn health_json(&self) -> Result<serde_json::Value> {
        self.transport()?.health_json().await
    }

    pub async fn query_with_options(
        &self,
        sql: &str,
        options: QueryOptions,
    ) -> Result<QueryResult> {
        if sql.trim().is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "query SQL must not be empty",
            ));
        }
        self.transport()?.query_with_options(sql, options).await
    }

    /// Parameterized query with explicit per-request read consistency options.
    pub async fn query_with_params_and_options<P: IntoParams>(
        &self,
        sql: &str,
        params: P,
        options: QueryOptions,
    ) -> Result<QueryResult> {
        if sql.trim().is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "query SQL must not be empty",
            ));
        }
        let values = params.into_params();
        self.transport()?
            .query_with_params_and_options(sql, &values, options)
            .await
    }

    /// Server result envelope, preserving nested JSON and integer precision for bindings.
    pub async fn query_json(
        &self,
        sql: &str,
        params: &[Value],
        options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        if sql.trim().is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "query SQL must not be empty",
            ));
        }
        self.transport()?.query_json(sql, params, options).await
    }

    /// Insert JSON objects without narrowing integers in native language bindings.
    pub async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        if rows.iter().any(|row| !row.is_object()) {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "rows must be JSON objects",
            ));
        }
        if rows.is_empty() {
            return Ok(BulkInsertResult {
                affected: 0,
                rids: vec![],
                ids: vec![],
            });
        }
        self.transport()?.bulk_insert_json(collection, rows).await
    }

    /// Parameterized query — `$N` placeholders in `sql` are bound to
    /// `params[N-1]`. Empty params is equivalent to [`Self::query`].
    ///
    /// Native type mapping (driver-side, [`IntoValue`]):
    ///
    /// | Rust                    | Engine `Value` variant |
    /// |-------------------------|------------------------|
    /// | `i8..i64` / `u8..u32`   | `Integer` (i64)        |
    /// | `bool`                  | `Boolean`              |
    /// | `f32` / `f64`           | `Float` (f64)          |
    /// | `&str` / `String`       | `Text`                 |
    /// | `Vec<u8>` / `&[u8]`     | `Blob`                 |
    /// | `Vec<f32>` / `&[f32]`   | `Vector`               |
    /// | `Option<T>`             | `Null` when `None`     |
    /// | `serde_json::Value`     | `Json`                 |
    /// | [`Value::Timestamp`]    | `Timestamp` (seconds)  |
    /// | [`Value::Uuid`]         | `Uuid` (16 raw bytes)  |
    ///
    /// Every transport carries parameters end-to-end.
    pub async fn query_with<P: IntoParams>(&self, sql: &str, params: P) -> Result<QueryResult> {
        let values = params.into_params();
        self.transport()?.query_with(sql, &values).await
    }

    /// Parameterized execution for DML statements. This is an alias for
    /// [`Self::query_with`] because RedDB returns one query result envelope for
    /// SELECT and DML.
    pub async fn execute_with<P: IntoParams>(&self, sql: &str, params: P) -> Result<QueryResult> {
        self.query_with(sql, params).await
    }

    pub async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        self.transport()?.insert(collection, payload).await
    }

    pub async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        self.transport()?.bulk_insert(collection, payloads).await
    }

    pub async fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        self.transport()?.delete(collection, rid).await
    }

    pub fn documents(&self) -> DocumentClient<'_> {
        DocumentClient { db: self }
    }

    pub fn queue(&self) -> QueueClient<'_> {
        QueueClient { db: self }
    }

    /// Bind queue operations to one explicit queue name.
    pub fn queue_scope<'a>(&'a self, queue: &'a str) -> Result<ScopedQueueClient<'a>> {
        Ok(ScopedQueueClient {
            queue: self.queue(),
            name: sql_identifier(queue)?,
        })
    }

    pub fn kv_collection<'a>(&'a self, collection: &'a str) -> KvClient<'a> {
        KvClient {
            db: self,
            collection,
        }
    }

    /// Starts a transaction on this client's connection, so it needs an
    /// embedded or RedWire client. The server refuses it over HTTP and gRPC,
    /// where every request has its own connection. There, send `BEGIN`, the
    /// statements and `COMMIT` in one gRPC `BatchQuery`.
    pub async fn begin(&self) -> Result<QueryResult> {
        self.query("BEGIN").await
    }

    pub async fn commit(&self) -> Result<QueryResult> {
        self.query("COMMIT").await
    }

    pub async fn rollback(&self) -> Result<QueryResult> {
        self.query("ROLLBACK").await
    }

    pub async fn close(&self) -> Result<()> {
        if let Some(transport) = &self.transport {
            transport.close().await
        } else {
            Ok(())
        }
    }

    pub fn kv(&self) -> KvClient<'_> {
        KvClient {
            db: self,
            collection: "kv_default",
        }
    }

    pub fn config(&self) -> ConfigClient<'_> {
        self.config_collection("red.config")
    }

    pub fn vault(&self) -> VaultClient<'_> {
        self.vault_collection("red.vault")
    }

    pub fn config_collection<'a>(&'a self, collection: &'a str) -> ConfigClient<'a> {
        ConfigClient {
            db: self,
            collection,
        }
    }

    pub fn vault_collection<'a>(&'a self, collection: &'a str) -> VaultClient<'a> {
        VaultClient {
            db: self,
            collection,
        }
    }

    /// Bind secret operations to one explicit Vault collection.
    pub fn secrets<'a>(&'a self, collection: &'a str) -> Result<VaultClient<'a>> {
        kv_collection_identifier(collection)?;
        Ok(self.vault_collection(collection))
    }
}

#[derive(Debug)]
pub struct DocumentClient<'a> {
    db: &'a Reddb,
}

impl<'a> DocumentClient<'a> {
    pub async fn insert(&self, collection: &str, body: &JsonValue) -> Result<DocumentItem> {
        ensure_json_object("document body", body)?;
        let collection = sql_identifier(collection)?;
        self.db
            .query(&format!("CREATE DOCUMENT IF NOT EXISTS {collection}"))
            .await?;
        let result = self
            .db
            .query(&format!(
                "INSERT INTO {collection} DOCUMENT VALUES ({}) RETURNING *",
                json_inline_literal(body)
            ))
            .await?;
        document_item_from_first_row(result)
    }

    pub async fn get(&self, collection: &str, rid: &str) -> Result<DocumentItem> {
        let collection = sql_identifier(collection)?;
        let result = self
            .db
            .query(&format!(
                "SELECT * FROM {collection} WHERE rid = {} LIMIT 1",
                sql_string_literal(rid)
            ))
            .await?;
        document_item_from_first_row(result)
    }

    pub async fn list(&self, collection: &str, options: ListOptions<'_>) -> Result<ListResult> {
        let collection = sql_identifier(collection)?;
        let result = self
            .db
            .query(&select_sql(&collection, "*", &options))
            .await?;
        Ok(ListResult {
            affected: result.affected,
            items: result.rows,
        })
    }

    pub async fn filter(&self, collection: &str, filter: &str) -> Result<ListResult> {
        self.list(collection, ListOptions::new().filter(filter))
            .await
    }

    pub async fn patch(
        &self,
        collection: &str,
        rid: &str,
        patch: &JsonValue,
    ) -> Result<DocumentItem> {
        let entries = patch.as_object().ok_or_else(|| {
            ClientError::new(
                ErrorCode::InvalidArgument,
                "document patch must be a JSON object",
            )
        })?;
        if entries.is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "document patch must contain at least one field",
            ));
        }
        let collection = sql_identifier(collection)?;
        let assignments = entries
            .iter()
            .map(|(field, value)| {
                Ok(format!(
                    "{} = {}",
                    sql_identifier(field)?,
                    json_value_literal(value)
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let result = self
            .db
            .query(&format!(
                "UPDATE {collection} SET {} WHERE rid = {} RETURNING *",
                assignments.join(", "),
                sql_string_literal(rid)
            ))
            .await?;
        document_item_from_first_row(result)
    }

    pub async fn delete(&self, collection: &str, rid: &str) -> Result<DeleteResult> {
        let collection = sql_identifier(collection)?;
        let result = self
            .db
            .query(&format!(
                "DELETE FROM {collection} WHERE rid = {}",
                sql_string_literal(rid)
            ))
            .await?;
        Ok(DeleteResult {
            affected: result.affected,
            deleted: result.affected > 0,
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct QueueClient<'a> {
    db: &'a Reddb,
}

#[derive(Debug, Clone)]
pub struct ScopedQueueClient<'a> {
    queue: QueueClient<'a>,
    name: String,
}

#[derive(Debug, Clone)]
pub struct QueueMessage {
    pub message_id: Option<String>,
    pub delivery_id: String,
    pub payload: Option<ValueOut>,
    pub consumer: Option<String>,
    pub delivery_count: Option<u64>,
    pub raw: Row,
}

#[derive(Debug, Clone, Default)]
pub struct QueuePushOptions {
    pub priority: Option<i32>,
    pub key: Option<String>,
    pub dedup: Option<String>,
    pub delay: Option<String>,
    pub at: Option<u64>,
}

impl QueuePushOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn dedup(mut self, dedup: impl Into<String>) -> Self {
        self.dedup = Some(dedup.into());
        self
    }

    pub fn delay(mut self, delay: impl Into<String>) -> Self {
        self.delay = Some(delay.into());
        self
    }

    pub fn at(mut self, at: u64) -> Self {
        self.at = Some(at);
        self
    }
}

impl<'a> QueueClient<'a> {
    pub async fn create(&self, queue: &str) -> Result<QueryResult> {
        self.db
            .query(&format!(
                "CREATE QUEUE IF NOT EXISTS {}",
                sql_identifier(queue)?
            ))
            .await
    }

    pub async fn push(
        &self,
        queue: &str,
        value: &JsonValue,
        options: QueuePushOptions,
    ) -> Result<QueryResult> {
        if options.key.is_some() && (options.delay.is_some() || options.at.is_some()) {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT",
            ));
        }
        self.db
            .query(&format!(
                "QUEUE PUSH {} {}{}",
                sql_identifier(queue)?,
                json_value_literal(value),
                queue_push_options_sql(&options)
            ))
            .await
    }

    pub async fn peek(&self, queue: &str, limit: Option<u64>) -> Result<ListResult> {
        let mut sql = format!("QUEUE PEEK {}", sql_identifier(queue)?);
        if let Some(limit) = limit {
            sql.push_str(&format!(" {limit}"));
        }
        let result = self.db.query(&sql).await?;
        Ok(ListResult {
            affected: result.affected,
            items: result.rows,
        })
    }

    pub async fn pop(&self, queue: &str) -> Result<ListResult> {
        let result = self
            .db
            .query(&format!("QUEUE POP {}", sql_identifier(queue)?))
            .await?;
        Ok(ListResult {
            affected: result.affected,
            items: result.rows,
        })
    }

    pub async fn len(&self, queue: &str) -> Result<u64> {
        let result = self
            .db
            .query(&format!("QUEUE LEN {}", sql_identifier(queue)?))
            .await?;
        row_value(&result.rows, "len")
            .and_then(value_as_u64)
            .ok_or_else(|| ClientError::new(ErrorCode::InvalidResponse, "QUEUE LEN missing len"))
    }

    pub async fn purge(&self, queue: &str) -> Result<DeleteResult> {
        let result = self
            .db
            .query(&format!("QUEUE PURGE {}", sql_identifier(queue)?))
            .await?;
        Ok(DeleteResult {
            affected: result.affected,
            deleted: result.affected > 0,
        })
    }

    /// `QUEUE READ … WAIT <wait>` — block until a message is available
    /// for `consumer` on `queue` (optionally scoped to `group`), the
    /// `wait` budget elapses, or the server cancels.
    ///
    /// Timeout returns an empty `ListResult` — the same shape an empty
    /// non-waiting read would produce — never an error. Cancellation
    /// and cap rejection surface as `ClientError`s from the underlying
    /// transport (PRD #718 slice C). `wait` must be specified — there
    /// is no infinite-wait default.
    pub async fn read_wait(
        &self,
        queue: &str,
        consumer: &str,
        wait: std::time::Duration,
        opts: QueueReadWaitOptions<'_>,
    ) -> Result<ListResult> {
        let messages = self.read_wait_entries(queue, consumer, wait, opts).await?;
        Ok(ListResult {
            affected: messages.len() as u64,
            items: messages.into_iter().map(|message| message.raw).collect(),
        })
    }

    /// Like [`Self::read_wait`], but preserves the opaque delivery handle.
    pub async fn read_wait_entries(
        &self,
        queue: &str,
        consumer: &str,
        wait: std::time::Duration,
        opts: QueueReadWaitOptions<'_>,
    ) -> Result<Vec<QueueMessage>> {
        let queue = sql_identifier(queue)?;
        let consumer = sql_identifier(consumer)?;
        let group = match opts.group {
            Some(g) => format!(" GROUP {}", sql_identifier(g)?),
            None => String::new(),
        };
        let count = match opts.count {
            Some(c) => format!(" COUNT {c}"),
            None => String::new(),
        };
        let wait_ms = wait.as_millis() as u64;
        let sql = format!("QUEUE READ {queue}{group} CONSUMER {consumer}{count} WAIT {wait_ms}ms");
        let result = self.db.query(&sql).await?;
        result
            .rows
            .into_iter()
            .map(queue_message_from_row)
            .collect()
    }
}

/// Optional knobs for [`QueueClient::read_wait`].
#[derive(Debug, Default, Clone, Copy)]
pub struct QueueReadWaitOptions<'a> {
    /// Consumer group. When `None`, the server uses the queue's
    /// default fan-out group.
    pub group: Option<&'a str>,
    /// Maximum number of messages to deliver. Defaults to 1 server-side.
    pub count: Option<u32>,
}

#[derive(Debug, Clone, Copy)]
pub struct QueueConsumerOptions<'a> {
    pub consumer: &'a str,
    pub group: Option<&'a str>,
    pub wait: std::time::Duration,
    pub retry_delay: Option<&'a str>,
}

/// Bounded exponential backoff for transient receive failures.
#[derive(Debug, Clone, Copy)]
pub struct QueueReceiveBackoff {
    pub initial: std::time::Duration,
    pub max: std::time::Duration,
    pub multiplier: f64,
    pub jitter: bool,
}

impl Default for QueueReceiveBackoff {
    fn default() -> Self {
        Self {
            initial: std::time::Duration::from_millis(250),
            max: std::time::Duration::from_secs(30),
            multiplier: 2.0,
            jitter: true,
        }
    }
}

/// Options for [`ScopedQueueClient::worker`].
#[derive(Debug, Clone)]
pub struct QueueWorkerOptions {
    pub consumer: String,
    pub group: Option<String>,
    pub wait: std::time::Duration,
    pub retry_delay: Option<String>,
    pub concurrency: usize,
    pub receive_backoff: QueueReceiveBackoff,
    pub lease_heartbeat: Option<std::time::Duration>,
    pub handler_timeout: Option<std::time::Duration>,
}

impl QueueWorkerOptions {
    pub fn new(consumer: impl Into<String>) -> Self {
        Self {
            consumer: consumer.into(),
            group: None,
            wait: std::time::Duration::from_secs(30),
            retry_delay: None,
            concurrency: 1,
            receive_backoff: QueueReceiveBackoff::default(),
            lease_heartbeat: None,
            handler_timeout: None,
        }
    }

    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    pub fn wait(mut self, wait: std::time::Duration) -> Self {
        self.wait = wait;
        self
    }

    pub fn retry_delay(mut self, retry_delay: impl Into<String>) -> Self {
        self.retry_delay = Some(retry_delay.into());
        self
    }

    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    pub fn receive_backoff(mut self, receive_backoff: QueueReceiveBackoff) -> Self {
        self.receive_backoff = receive_backoff;
        self
    }

    pub fn lease_heartbeat(mut self, lease_heartbeat: std::time::Duration) -> Self {
        self.lease_heartbeat = Some(lease_heartbeat);
        self
    }

    pub fn handler_timeout(mut self, handler_timeout: std::time::Duration) -> Self {
        self.handler_timeout = Some(handler_timeout);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueWorkerState {
    Idle,
    Running,
    Paused,
    Stopping,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueWorkerStatus {
    pub state: QueueWorkerState,
    pub is_running: bool,
    pub is_paused: bool,
    pub in_flight: usize,
    pub concurrency: usize,
}

#[derive(Debug)]
struct QueueWorkerShared {
    state: std::sync::atomic::AtomicU8,
    started: std::sync::atomic::AtomicBool,
    paused: std::sync::atomic::AtomicBool,
    stopping: std::sync::atomic::AtomicBool,
    aborted: std::sync::atomic::AtomicBool,
    in_flight: std::sync::atomic::AtomicUsize,
    concurrency: usize,
    changed: tokio::sync::Notify,
}

/// Cloneable lifecycle handle for a running queue worker.
#[derive(Debug, Clone)]
pub struct QueueWorkerControl {
    shared: std::sync::Arc<QueueWorkerShared>,
}

impl QueueWorkerControl {
    pub fn pause(&self) {
        use std::sync::atomic::Ordering;
        if self.shared.state.load(Ordering::Acquire)
            == queue_worker_state_code(QueueWorkerState::Running)
        {
            self.shared.paused.store(true, Ordering::Release);
            self.shared.state.store(
                queue_worker_state_code(QueueWorkerState::Paused),
                Ordering::Release,
            );
        }
    }

    pub fn resume(&self) {
        use std::sync::atomic::Ordering;
        if self.shared.paused.swap(false, Ordering::AcqRel) {
            self.shared.state.store(
                queue_worker_state_code(QueueWorkerState::Running),
                Ordering::Release,
            );
            self.shared.changed.notify_waiters();
        }
    }

    /// Stop receiving new deliveries and let in-flight handlers settle.
    pub fn stop(&self) {
        use std::sync::atomic::Ordering;
        self.shared.stopping.store(true, Ordering::Release);
        self.shared.paused.store(false, Ordering::Release);
        let state = self.shared.state.load(Ordering::Acquire);
        if state != queue_worker_state_code(QueueWorkerState::Idle)
            && state != queue_worker_state_code(QueueWorkerState::Stopped)
            && state != queue_worker_state_code(QueueWorkerState::Failed)
        {
            self.shared.state.store(
                queue_worker_state_code(QueueWorkerState::Stopping),
                Ordering::Release,
            );
        }
        self.shared.changed.notify_waiters();
    }

    /// Stop immediately, cancelling in-flight handler futures by dropping them.
    pub fn abort(&self) {
        use std::sync::atomic::Ordering;
        self.shared.aborted.store(true, Ordering::Release);
        self.stop();
    }

    pub fn status(&self) -> QueueWorkerStatus {
        use std::sync::atomic::Ordering;
        let state = queue_worker_state(self.shared.state.load(Ordering::Acquire));
        QueueWorkerStatus {
            state,
            is_running: matches!(state, QueueWorkerState::Running | QueueWorkerState::Paused),
            is_paused: self.shared.paused.load(Ordering::Acquire),
            in_flight: self.shared.in_flight.load(Ordering::Acquire),
            concurrency: self.shared.concurrency,
        }
    }
}

#[derive(Debug)]
pub struct QueueWorker<'a> {
    queue: ScopedQueueClient<'a>,
    options: QueueWorkerOptions,
    control: QueueWorkerControl,
}

const fn queue_worker_state_code(state: QueueWorkerState) -> u8 {
    match state {
        QueueWorkerState::Idle => 0,
        QueueWorkerState::Running => 1,
        QueueWorkerState::Paused => 2,
        QueueWorkerState::Stopping => 3,
        QueueWorkerState::Stopped => 4,
        QueueWorkerState::Failed => 5,
    }
}

const fn queue_worker_state(code: u8) -> QueueWorkerState {
    match code {
        1 => QueueWorkerState::Running,
        2 => QueueWorkerState::Paused,
        3 => QueueWorkerState::Stopping,
        4 => QueueWorkerState::Stopped,
        5 => QueueWorkerState::Failed,
        _ => QueueWorkerState::Idle,
    }
}

impl<'a> ScopedQueueClient<'a> {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn push(&self, value: &JsonValue, options: QueuePushOptions) -> Result<QueryResult> {
        self.queue.push(&self.name, value, options).await
    }

    pub async fn len(&self) -> Result<u64> {
        self.queue.len(&self.name).await
    }

    pub async fn read_wait_entries(
        &self,
        consumer: &str,
        wait: std::time::Duration,
        options: QueueReadWaitOptions<'_>,
    ) -> Result<Vec<QueueMessage>> {
        self.queue
            .read_wait_entries(&self.name, consumer, wait, options)
            .await
    }

    pub async fn ack(&self, delivery_id: &str) -> Result<QueryResult> {
        if delivery_id.is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue delivery_id must be non-empty",
            ));
        }
        self.queue
            .db
            .query(&format!(
                "QUEUE ACK {} WITH delivery_id = {}",
                self.name,
                sql_string_literal(delivery_id)
            ))
            .await
    }

    pub async fn nack(&self, delivery_id: &str, retry_delay: Option<&str>) -> Result<QueryResult> {
        if delivery_id.is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue delivery_id must be non-empty",
            ));
        }
        let delay = match retry_delay {
            Some(delay) if valid_duration_literal(delay) => format!(" WITH DELAY {delay}"),
            Some(_) => {
                return Err(ClientError::new(
                    ErrorCode::InvalidArgument,
                    "invalid queue retry delay",
                ))
            }
            None => String::new(),
        };
        self.queue
            .db
            .query(&format!(
                "QUEUE NACK {} WITH delivery_id = {}{delay}",
                self.name,
                sql_string_literal(delivery_id)
            ))
            .await
    }

    /// Refresh the visibility deadline using the queue's current lock policy.
    pub async fn extend(&self, delivery_id: &str) -> Result<QueryResult> {
        if delivery_id.is_empty() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue delivery_id must be non-empty",
            ));
        }
        self.queue
            .db
            .query(&format!(
                "QUEUE EXTEND {} WITH delivery_id = {}",
                self.name,
                sql_string_literal(delivery_id)
            ))
            .await
    }

    /// Build a managed at-least-once worker without starting it.
    pub fn worker(&self, options: QueueWorkerOptions) -> Result<QueueWorker<'a>> {
        sql_identifier(&options.consumer)?;
        if let Some(group) = options.group.as_deref() {
            sql_identifier(group)?;
        }
        if options.wait.is_zero() {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue worker wait must be greater than zero",
            ));
        }
        if !(1..=128).contains(&options.concurrency) {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue worker concurrency must be between 1 and 128",
            ));
        }
        if options.receive_backoff.initial.is_zero()
            || options.receive_backoff.max < options.receive_backoff.initial
            || !options.receive_backoff.multiplier.is_finite()
            || options.receive_backoff.multiplier < 1.0
        {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "invalid queue receive backoff",
            ));
        }
        if options
            .lease_heartbeat
            .is_some_and(|duration| duration.is_zero())
            || options
                .handler_timeout
                .is_some_and(|duration| duration.is_zero())
        {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue worker heartbeat and timeout must be greater than zero",
            ));
        }
        if let Some(delay) = options.retry_delay.as_deref() {
            if !valid_duration_literal(delay) {
                return Err(ClientError::new(
                    ErrorCode::InvalidArgument,
                    "invalid queue retry delay",
                ));
            }
        }
        let shared = std::sync::Arc::new(QueueWorkerShared {
            state: std::sync::atomic::AtomicU8::new(queue_worker_state_code(
                QueueWorkerState::Idle,
            )),
            started: std::sync::atomic::AtomicBool::new(false),
            paused: std::sync::atomic::AtomicBool::new(false),
            stopping: std::sync::atomic::AtomicBool::new(false),
            aborted: std::sync::atomic::AtomicBool::new(false),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            concurrency: options.concurrency,
            changed: tokio::sync::Notify::new(),
        });
        Ok(QueueWorker {
            queue: self.clone(),
            options,
            control: QueueWorkerControl { shared },
        })
    }

    /// Run a sequential at-least-once consumer until `stopping` becomes true.
    ///
    /// The caller should dedicate this connection to the consumer. A successful
    /// handler is ACKed; a failed handler is NACKed before the error is returned.
    pub async fn consume<F, Fut>(
        &self,
        options: QueueConsumerOptions<'_>,
        stopping: &std::sync::atomic::AtomicBool,
        mut handle: F,
    ) -> Result<()>
    where
        F: FnMut(QueueMessage) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        sql_identifier(options.consumer)?;
        if let Some(group) = options.group {
            sql_identifier(group)?;
        }
        if let Some(delay) = options.retry_delay {
            if !valid_duration_literal(delay) {
                return Err(ClientError::new(
                    ErrorCode::InvalidArgument,
                    "invalid queue retry delay",
                ));
            }
        }
        while !stopping.load(std::sync::atomic::Ordering::Acquire) {
            let messages = self
                .read_wait_entries(
                    options.consumer,
                    options.wait,
                    QueueReadWaitOptions {
                        group: options.group,
                        count: Some(1),
                    },
                )
                .await?;
            let Some(message) = messages.into_iter().next() else {
                continue;
            };
            let delivery_id = message.delivery_id.clone();
            if let Err(handler_error) = handle(message).await {
                self.nack(&delivery_id, options.retry_delay).await?;
                return Err(handler_error);
            }
            self.ack(&delivery_id).await?;
        }
        Ok(())
    }
}

impl QueueWorker<'_> {
    pub fn control(&self) -> QueueWorkerControl {
        self.control.clone()
    }

    pub fn status(&self) -> QueueWorkerStatus {
        self.control.status()
    }

    /// Run until stopped, aborted, or the first unhandled error.
    pub async fn run<H, HF>(&self, handle: H) -> Result<()>
    where
        H: Fn(QueueMessage) -> HF + Sync,
        HF: std::future::Future<Output = Result<()>>,
    {
        self.run_with_error_handler(handle, |error, _message| async move { Err(error) })
            .await
    }

    /// Run with an error hook. Returning `Ok(())` from `on_error` keeps the
    /// worker alive; returning an error fails the worker and stops all lanes.
    pub async fn run_with_error_handler<H, HF, E, EF>(&self, handle: H, on_error: E) -> Result<()>
    where
        H: Fn(QueueMessage) -> HF + Sync,
        HF: std::future::Future<Output = Result<()>>,
        E: Fn(ClientError, Option<QueueMessage>) -> EF + Sync,
        EF: std::future::Future<Output = Result<()>>,
    {
        use futures_util::{stream::FuturesUnordered, StreamExt};
        use std::sync::atomic::Ordering;

        if self.control.shared.started.swap(true, Ordering::AcqRel) {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                "queue worker already started",
            ));
        }
        self.control.shared.state.store(
            queue_worker_state_code(QueueWorkerState::Running),
            Ordering::Release,
        );

        let mut lanes = FuturesUnordered::new();
        for _ in 0..self.options.concurrency {
            lanes.push(self.run_lane(&handle, &on_error));
        }
        let mut first_error = None;
        while let Some(result) = lanes.next().await {
            if let Err(error) = result {
                if first_error.is_none() {
                    first_error = Some(error);
                    self.control.stop();
                }
            }
        }
        self.control.shared.state.store(
            queue_worker_state_code(if first_error.is_some() {
                QueueWorkerState::Failed
            } else {
                QueueWorkerState::Stopped
            }),
            Ordering::Release,
        );
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn run_lane<H, HF, E, EF>(&self, handle: &H, on_error: &E) -> Result<()>
    where
        H: Fn(QueueMessage) -> HF + Sync,
        HF: std::future::Future<Output = Result<()>>,
        E: Fn(ClientError, Option<QueueMessage>) -> EF + Sync,
        EF: std::future::Future<Output = Result<()>>,
    {
        use std::sync::atomic::Ordering;

        let mut receive_failures = 0_u32;
        loop {
            if !self.wait_until_ready().await {
                return Ok(());
            }
            let read = self.queue.read_wait_entries(
                &self.options.consumer,
                self.options.wait,
                QueueReadWaitOptions {
                    group: self.options.group.as_deref(),
                    count: Some(1),
                },
            );
            tokio::pin!(read);
            let messages = tokio::select! {
                result = &mut read => result,
                () = self.control.shared.changed.notified() => {
                    if self.control.shared.stopping.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    continue;
                }
            };
            let messages = match messages {
                Ok(messages) => {
                    receive_failures = 0;
                    messages
                }
                Err(error) => {
                    on_error(error, None).await?;
                    receive_failures = receive_failures.saturating_add(1);
                    if !self.receive_backoff(receive_failures).await {
                        return Ok(());
                    }
                    continue;
                }
            };
            if let Some(message) = messages.into_iter().next() {
                self.process_message(message, handle, on_error).await?;
            }
        }
    }

    async fn process_message<H, HF, E, EF>(
        &self,
        message: QueueMessage,
        handle: &H,
        on_error: &E,
    ) -> Result<()>
    where
        H: Fn(QueueMessage) -> HF + Sync,
        HF: std::future::Future<Output = Result<()>>,
        E: Fn(ClientError, Option<QueueMessage>) -> EF + Sync,
        EF: std::future::Future<Output = Result<()>>,
    {
        use std::sync::atomic::Ordering;

        enum HandlerOutcome {
            Settled(Result<()>),
            LeaseLost(ClientError),
            TimedOut,
            Aborted,
        }

        self.control.shared.in_flight.fetch_add(1, Ordering::AcqRel);
        let outcome = {
            let handler = handle(message.clone());
            tokio::pin!(handler);
            let heartbeat = async {
                let Some(period) = self.options.lease_heartbeat else {
                    return std::future::pending::<Result<()>>().await;
                };
                loop {
                    tokio::time::sleep(period).await;
                    self.queue.extend(&message.delivery_id).await?;
                }
            };
            tokio::pin!(heartbeat);
            let timeout = async {
                match self.options.handler_timeout {
                    Some(timeout) => tokio::time::sleep(timeout).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(timeout);
            let abort = async {
                loop {
                    let changed = self.control.shared.changed.notified();
                    if self.control.shared.aborted.load(Ordering::Acquire) {
                        return;
                    }
                    changed.await;
                }
            };
            tokio::pin!(abort);
            tokio::select! {
                biased;
                () = &mut abort => HandlerOutcome::Aborted,
                result = &mut heartbeat => match result {
                    Err(error) => HandlerOutcome::LeaseLost(error),
                    Ok(()) => unreachable!("queue heartbeat only completes on error"),
                },
                () = &mut timeout => HandlerOutcome::TimedOut,
                result = &mut handler => HandlerOutcome::Settled(result),
            }
        };
        self.control.shared.in_flight.fetch_sub(1, Ordering::AcqRel);

        match outcome {
            HandlerOutcome::Settled(Ok(())) => {
                if let Err(error) = self.queue.ack(&message.delivery_id).await {
                    on_error(error, Some(message)).await?;
                }
            }
            HandlerOutcome::Settled(Err(mut error)) => {
                if let Err(nack_error) = self
                    .queue
                    .nack(&message.delivery_id, self.options.retry_delay.as_deref())
                    .await
                {
                    error.message = format!("{}; queue NACK failed: {nack_error}", error.message);
                }
                on_error(error, Some(message)).await?;
            }
            HandlerOutcome::LeaseLost(error) => {
                // Ownership is no longer certain. Never ACK or NACK this delivery.
                on_error(error, Some(message)).await?;
            }
            HandlerOutcome::TimedOut => {
                let mut error = ClientError::new(
                    ErrorCode::QueueHandlerTimeout,
                    format!(
                        "queue handler exceeded {:?}",
                        self.options
                            .handler_timeout
                            .expect("timeout outcome has duration")
                    ),
                );
                if let Err(nack_error) = self
                    .queue
                    .nack(&message.delivery_id, self.options.retry_delay.as_deref())
                    .await
                {
                    error.message =
                        format!("queue handler timed out and NACK failed: {nack_error}");
                }
                on_error(error, Some(message)).await?;
            }
            HandlerOutcome::Aborted => {}
        }
        Ok(())
    }

    async fn wait_until_ready(&self) -> bool {
        use std::sync::atomic::Ordering;

        loop {
            if self.control.shared.stopping.load(Ordering::Acquire) {
                return false;
            }
            if !self.control.shared.paused.load(Ordering::Acquire) {
                return true;
            }
            let changed = self.control.shared.changed.notified();
            if !self.control.shared.paused.load(Ordering::Acquire) {
                continue;
            }
            changed.await;
        }
    }

    async fn receive_backoff(&self, failures: u32) -> bool {
        use std::sync::atomic::Ordering;

        let options = self.options.receive_backoff;
        let exponent = i32::try_from(failures.saturating_sub(1)).unwrap_or(i32::MAX);
        let multiplier = options.multiplier.powi(exponent);
        let max_seconds = options.max.as_secs_f64();
        let mut seconds = (options.initial.as_secs_f64() * multiplier).min(max_seconds);
        if options.jitter {
            let mut random = [0_u8; 8];
            if getrandom::fill(&mut random).is_ok() {
                seconds *= u64::from_le_bytes(random) as f64 / u64::MAX as f64;
            }
        }
        let sleep = tokio::time::sleep(std::time::Duration::from_secs_f64(seconds));
        tokio::pin!(sleep);
        tokio::select! {
            () = &mut sleep => true,
            () = self.control.shared.changed.notified() => {
                !self.control.shared.stopping.load(Ordering::Acquire)
            }
        }
    }
}

#[derive(Debug)]
pub struct KvClient<'a> {
    db: &'a Reddb,
    collection: &'a str,
}

impl<'a> KvClient<'a> {
    pub async fn set(&self, key: &str, value: JsonValue) -> Result<QueryResult> {
        self.put(key, value, &[]).await
    }

    pub async fn put(&self, key: &str, value: JsonValue, tags: &[&str]) -> Result<QueryResult> {
        let tag_clause = if tags.is_empty() {
            String::new()
        } else {
            format!(
                " TAGS [{}]",
                tags.iter()
                    .map(|tag| kv_tag_literal(tag))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        self.db
            .query(&format!(
                "KV PUT {}.{} = {}{}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key),
                json_value_literal(&value),
                tag_clause
            ))
            .await
    }

    pub async fn get(&self, key: &str) -> Result<Option<KvItem>> {
        let result = self
            .db
            .query(&format!(
                "KV GET {}.{}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key)
            ))
            .await?;
        Ok(kv_item_from_rows(&result.rows))
    }

    pub async fn exists(&self, key: &str) -> Result<ExistsResult> {
        Ok(ExistsResult {
            exists: self.get(key).await?.is_some(),
        })
    }

    pub async fn delete(&self, key: &str) -> Result<DeleteResult> {
        let result = self
            .db
            .query(&format!(
                "KV DELETE {}.{}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key)
            ))
            .await?;
        Ok(DeleteResult {
            affected: result.affected,
            deleted: result.affected > 0,
        })
    }

    pub async fn list(&self, options: ListOptions<'_>) -> Result<ListResult> {
        let collection = sql_identifier(self.collection)?;
        let result = self
            .db
            .query(&select_sql(&collection, "key, value", &options))
            .await?;
        Ok(ListResult {
            affected: result.affected,
            items: result.rows,
        })
    }

    pub async fn invalidate_tags(&self, tags: &[&str]) -> Result<u64> {
        let result = self
            .db
            .query(&format!(
                "INVALIDATE TAGS [{}] FROM {}",
                tags.iter()
                    .map(|tag| kv_tag_literal(tag))
                    .collect::<Vec<_>>()
                    .join(", "),
                kv_collection_identifier(self.collection)?
            ))
            .await?;
        Ok(result.affected)
    }

    pub async fn watch(&self, key: &str) -> Result<Vec<KvWatchEvent>> {
        self.watch_from_lsn(key, None).await
    }

    pub async fn watch_from_lsn(
        &self,
        key: &str,
        from_lsn: Option<u64>,
    ) -> Result<Vec<KvWatchEvent>> {
        self.db
            .transport()?
            .watch_kv(self.collection, key, from_lsn)
            .await
    }

    pub async fn watch_prefix(&self, prefix: &str) -> Result<Vec<KvWatchEvent>> {
        self.watch_prefix_from_lsn(prefix, None).await
    }

    pub async fn watch_prefix_from_lsn(
        &self,
        prefix: &str,
        from_lsn: Option<u64>,
    ) -> Result<Vec<KvWatchEvent>> {
        let key = format!("{prefix}.*");
        self.watch_from_lsn(&key, from_lsn).await
    }
}

#[derive(Debug)]
pub struct ConfigClient<'a> {
    db: &'a Reddb,
    collection: &'a str,
}

impl<'a> ConfigClient<'a> {
    pub async fn put(&self, key: &str, value: JsonValue, tags: &[&str]) -> Result<QueryResult> {
        let mut sql = format!(
            "PUT CONFIG {} {} = {}",
            kv_collection_identifier(self.collection)?,
            kv_path_segment(key),
            json_value_literal(&value)
        );
        append_tag_clause(&mut sql, tags);
        self.db.query(&sql).await
    }

    pub async fn put_secret_ref(
        &self,
        key: &str,
        vault_collection: &str,
        vault_key: &str,
        tags: &[&str],
    ) -> Result<QueryResult> {
        let mut sql = format!(
            "PUT CONFIG {} {} = SECRET_REF(vault, {}.{})",
            kv_collection_identifier(self.collection)?,
            kv_path_segment(key),
            kv_collection_identifier(vault_collection)?,
            kv_path_segment(vault_key)
        );
        append_tag_clause(&mut sql, tags);
        self.db.query(&sql).await
    }

    pub async fn get(&self, key: &str) -> Result<QueryResult> {
        self.db
            .query(&format!(
                "GET CONFIG {} {}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key)
            ))
            .await
    }

    pub async fn resolve(&self, key: &str) -> Result<QueryResult> {
        self.db
            .query(&format!(
                "RESOLVE CONFIG {} {}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key)
            ))
            .await
    }
}

#[derive(Debug)]
pub struct VaultClient<'a> {
    db: &'a Reddb,
    collection: &'a str,
}

impl<'a> VaultClient<'a> {
    pub async fn put(&self, key: &str, value: JsonValue, tags: &[&str]) -> Result<QueryResult> {
        let mut sql = format!(
            "VAULT PUT {}.{} = {}",
            kv_collection_identifier(self.collection)?,
            kv_path_segment(key),
            json_value_literal(&value)
        );
        append_tag_clause(&mut sql, tags);
        self.db.query(&sql).await
    }

    pub async fn get(&self, key: &str) -> Result<QueryResult> {
        self.db
            .query(&format!(
                "VAULT GET {}.{}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key)
            ))
            .await
    }

    pub async fn unseal(&self, key: &str) -> Result<QueryResult> {
        self.reveal(key).await
    }

    pub async fn reveal(&self, key: &str) -> Result<QueryResult> {
        self.db
            .query(&format!(
                "VAULT REVEAL {}.{}",
                kv_collection_identifier(self.collection)?,
                kv_path_segment(key)
            ))
            .await
    }
}

fn append_tag_clause(sql: &mut String, tags: &[&str]) {
    if tags.is_empty() {
        return;
    }
    sql.push_str(" TAGS [");
    sql.push_str(
        &tags
            .iter()
            .map(|tag| kv_tag_literal(tag))
            .collect::<Vec<_>>()
            .join(", "),
    );
    sql.push(']');
}

fn sql_identifier(value: &str) -> Result<String> {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return Err(ClientError::new(
            ErrorCode::InvalidArgument,
            "identifier must not be empty",
        ));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(ClientError::new(
            ErrorCode::InvalidArgument,
            format!("invalid identifier `{value}`"),
        ));
    }
    if chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
        Ok(value.to_string())
    } else {
        Err(ClientError::new(
            ErrorCode::InvalidArgument,
            format!("invalid identifier `{value}`"),
        ))
    }
}

fn kv_collection_identifier(value: &str) -> Result<String> {
    let mut parts = Vec::new();
    for part in value.split('.') {
        parts.push(sql_identifier(part)?);
    }
    Ok(parts.join("."))
}

fn kv_path_segment(value: &str) -> String {
    if is_plain_path_segment(value) {
        value.to_string()
    } else {
        sql_string_literal(value)
    }
}

fn is_plain_path_segment(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
}

fn json_value_literal(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "NULL".to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::String(value) => sql_string_literal(value),
        JsonValue::Array(_) | JsonValue::Object(_) => value.to_json_string(),
    }
}

fn queue_push_options_sql(options: &QueuePushOptions) -> String {
    let mut sql = String::new();
    if let Some(priority) = options.priority {
        sql.push_str(&format!(" PRIORITY {priority}"));
    }
    if let Some(key) = &options.key {
        sql.push_str(&format!(" KEY {}", sql_string_literal(key)));
    }
    if let Some(dedup) = &options.dedup {
        sql.push_str(&format!(" DEDUP {}", sql_string_literal(dedup)));
    }
    if let Some(delay) = &options.delay {
        sql.push_str(&format!(" DELAY {delay}"));
    }
    if let Some(at) = options.at {
        sql.push_str(&format!(" AVAILABLE AT {at}"));
    }
    sql
}

fn queue_message_from_row(row: Row) -> Result<QueueMessage> {
    let value = |name: &str| {
        row.iter()
            .find(|(column, _)| column == name)
            .map(|(_, value)| value)
    };
    let delivery_id = value("delivery_id")
        .and_then(value_as_string)
        .ok_or_else(|| {
            ClientError::new(
                ErrorCode::InvalidResponse,
                "queue delivery is missing delivery_id",
            )
        })?;
    Ok(QueueMessage {
        message_id: value("message_id").and_then(value_as_string),
        delivery_id,
        payload: value("payload").cloned(),
        consumer: value("consumer").and_then(value_as_string),
        delivery_count: value("delivery_count").and_then(value_as_u64),
        raw: row,
    })
}

fn valid_duration_literal(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index == 0 {
        return false;
    }
    if index < bytes.len() && bytes[index] == b'.' {
        index += 1;
        let fractional_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index == fractional_start {
            return false;
        }
    }
    matches!(
        &value[index..],
        "" | "ms"
            | "s"
            | "sec"
            | "secs"
            | "m"
            | "min"
            | "mins"
            | "h"
            | "hr"
            | "hrs"
            | "d"
            | "day"
            | "days"
    )
}

/// ADR 0067 (#1709): a document body is emitted as an inline strict-JSON
/// literal (`DOCUMENT VALUES ({...})`), not the removed quoted-string
/// coercion. Callers guarantee `value` is a JSON object.
fn json_inline_literal(value: &JsonValue) -> String {
    value.to_json_string()
}

fn kv_tag_literal(value: &str) -> String {
    sql_string_literal(value)
}

fn sql_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn ensure_json_object(name: &str, value: &JsonValue) -> Result<()> {
    if value.as_object().is_some() {
        Ok(())
    } else {
        Err(ClientError::new(
            ErrorCode::InvalidArgument,
            format!("{name} must be a JSON object"),
        ))
    }
}

fn select_sql(collection: &str, columns: &str, options: &ListOptions<'_>) -> String {
    let mut sql = format!("SELECT {columns} FROM {collection}");
    if let Some(filter) = options.filter {
        sql.push_str(" WHERE ");
        sql.push_str(filter);
    }
    if let Some(order_by) = options.order_by {
        sql.push_str(" ORDER BY ");
        sql.push_str(order_by);
    }
    if let Some(limit) = options.limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    sql
}

fn document_item_from_first_row(result: QueryResult) -> Result<DocumentItem> {
    let Some(row) = result.rows.into_iter().next() else {
        return Err(ClientError::new(ErrorCode::NotFound, "document not found"));
    };
    let rid = row
        .iter()
        .find(|(column, _)| column == "rid")
        .and_then(|(_, value)| value_as_string(value))
        .ok_or_else(|| ClientError::new(ErrorCode::InvalidResponse, "document row missing rid"))?;
    Ok(DocumentItem { rid, fields: row })
}

fn kv_item_from_rows(rows: &[Row]) -> Option<KvItem> {
    let row = rows.first()?;
    let value = row
        .iter()
        .find(|(column, _)| column == "value")
        .map(|(_, value)| value.clone())?;
    let rid = row
        .iter()
        .find(|(column, _)| column == "rid")
        .map(|(_, value)| value);
    if matches!(rid, Some(ValueOut::Null)) && value == ValueOut::Null {
        return None;
    }
    let collection = row
        .iter()
        .find(|(column, _)| column == "collection")
        .and_then(|(_, value)| value_as_string(value))
        .unwrap_or_default();
    let key = row
        .iter()
        .find(|(column, _)| column == "key")
        .and_then(|(_, value)| value_as_string(value))
        .unwrap_or_default();
    Some(KvItem {
        collection,
        key,
        value,
    })
}

fn row_value<'a>(rows: &'a [Row], column: &str) -> Option<&'a ValueOut> {
    rows.first()?
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, value)| value)
}

fn value_as_string(value: &ValueOut) -> Option<String> {
    match value {
        ValueOut::String(value) => Some(value.clone()),
        ValueOut::Integer(value) => Some(value.to_string()),
        _ => None,
    }
}

fn value_as_u64(value: &ValueOut) -> Option<u64> {
    match value {
        ValueOut::Integer(value) => (*value).try_into().ok(),
        ValueOut::Float(value) if *value >= 0.0 => Some(*value as u64),
        ValueOut::String(value) => value.parse().ok(),
        _ => None,
    }
}

/// Crate version (matches the engine version when published in lockstep).
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// SDK Helper Spec version this driver conforms to.
///
/// Spec §14 asks every official driver to expose a `helper_spec_version`
/// constant so cross-driver CI dashboards can assert all drivers track the
/// same contract. Rust is the reference implementation: `reddb-io-client`
/// ≥ 1.2.0 satisfies Helper Spec v1.0 (`docs/spec/sdk-helpers.md`).
pub const HELPER_SPEC_VERSION: &str = "1.0";

#[cfg(test)]
mod helper_spec_tests {
    use super::HELPER_SPEC_VERSION;

    #[test]
    fn helper_spec_version_is_pinned() {
        assert_eq!(HELPER_SPEC_VERSION, "1.0");
    }
}
