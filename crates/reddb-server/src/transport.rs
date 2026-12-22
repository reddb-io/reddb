//! Transport listener descriptors and readiness state.
//!
//! These contracts are shared by process bootstrap and the HTTP health
//! surface. They intentionally live outside both so neither layer imports
//! the other's implementation details.

pub(crate) mod execution_admission;
#[cfg(not(target_family = "wasm"))]
pub(crate) mod ingress_connection;
pub(crate) mod overload;
pub mod schema_l2_cache;

pub use execution_admission::{
    execution_admission_gate_disabled, AdmissionShieldSnapshot, ExecutionAdmissionError,
    PreAuthAdmission, PreAuthAdmissionSnapshot, PreAuthPermit, TransactionAdmissionGate,
    TransactionAdmissionSnapshot, TransactionPermit, DISABLE_EXECUTION_ADMISSION_GATE_ENV,
};
pub use overload::{render_pre_auth_overload_problem, render_transaction_overload_problem};
pub use schema_l2_cache::{SchemaL2CacheStats, SharedSchemaL2Cache, DEFAULT_SCHEMA_L2_MAX_ENTRIES};

/// Largest gRPC message accepted on the way in or produced on the way
/// out. Bulk inserts ride on this, so it is generous, but it is no longer
/// 256 MiB: that let one request pin a quarter gigabyte of decoded
/// protobuf per stream before any handler ran. Override with
/// `REDDB_GRPC_MAX_MESSAGE_BYTES`; a malformed value keeps the default.
pub(crate) fn grpc_max_message_bytes() -> usize {
    const DEFAULT: usize = 32 * 1024 * 1024;
    std::env::var("REDDB_GRPC_MAX_MESSAGE_BYTES")
        .ok()
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT)
}

/// Kept free in every WAL stream message for its own fields.
const WAL_STREAM_ENVELOPE_RESERVE: usize = 64 * 1024;

/// Bytes one WAL stream message can use for replication records.
pub(crate) fn grpc_wal_stream_budget() -> usize {
    grpc_max_message_bytes().saturating_sub(WAL_STREAM_ENVELOPE_RESERVE)
}

/// Largest serialized entity a primary accepts. The rest of the budget is for
/// what its replication record adds: names, metadata and the previous key.
pub(crate) fn max_replicated_entity_bytes() -> usize {
    let budget = grpc_wal_stream_budget();
    budget - budget / 16
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Router,
    Http,
    Https,
    Grpc,
    GrpcTls,
    Wire,
    WireTls,
    Postgres,
}

impl TransportKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Router => "router",
            Self::Http => "http",
            Self::Https => "https",
            Self::Grpc => "grpc",
            Self::GrpcTls => "grpc-tls",
            Self::Wire => "wire",
            Self::WireTls => "wire-tls",
            Self::Postgres => "pg-wire",
        }
    }
}

/// What a listener's exit means for the node that hosts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportRole {
    /// The shape's own transport. Losing its bind ends the boot and its
    /// accept loop returning ends the process.
    Primary,
    /// A listener attached to another shape's node. It is spawned and
    /// forgotten: its exit is logged and the node keeps serving.
    Secondary,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportDescriptor {
    pub kind: TransportKind,
    pub bind_addr: String,
    pub explicit: bool,
    pub role: TransportRole,
}

impl TransportDescriptor {
    pub fn new(
        kind: TransportKind,
        bind_addr: String,
        explicit: bool,
        role: TransportRole,
    ) -> Self {
        Self {
            kind,
            bind_addr,
            explicit,
            role,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransportSet {
    descriptors: Vec<TransportDescriptor>,
}

impl TransportSet {
    pub fn new(descriptors: Vec<TransportDescriptor>) -> Self {
        Self { descriptors }
    }

    pub fn descriptors(&self) -> &[TransportDescriptor] {
        &self.descriptors
    }

    pub fn is_empty(&self) -> bool {
        self.descriptors.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportListenerState {
    pub transport: String,
    pub bind_addr: String,
    pub explicit: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportListenerFailure {
    pub transport: String,
    pub bind_addr: String,
    pub explicit: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransportReadiness {
    pub active: Vec<TransportListenerState>,
    pub failed: Vec<TransportListenerFailure>,
}

impl TransportReadiness {
    pub(crate) fn active(&mut self, transport: &str, bind_addr: &str, explicit: bool) {
        self.active.push(TransportListenerState {
            transport: transport.to_string(),
            bind_addr: bind_addr.to_string(),
            explicit,
        });
    }

    pub(crate) fn failed(
        &mut self,
        transport: &str,
        bind_addr: &str,
        explicit: bool,
        reason: String,
    ) {
        self.failed.push(TransportListenerFailure {
            transport: transport.to_string(),
            bind_addr: bind_addr.to_string(),
            explicit,
            reason,
        });
    }
}

/// Whether `bind_addr` ("host:port", "[v6]:port" or "localhost:port")
/// names a loopback host. Shared by the PG-wire trust-auth rule and the
/// plaintext-listener warning at boot.
pub(crate) fn is_loopback_bind(bind_addr: &str) -> bool {
    let host = bind_addr
        .rsplit_once(':')
        .map(|(host, _)| host.trim_matches(['[', ']']))
        .unwrap_or(bind_addr);
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<std::net::IpAddr>()
        .map(|addr| addr.is_loopback())
        .unwrap_or(false)
}
