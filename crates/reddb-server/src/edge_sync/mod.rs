//! ADR 0046 / ADR 0089 edge synchronization engine.
//!
//! Provides the core server and device synchronization primitives shared across
//! offline devices, optional redundant gateways, forwarding mesh peers, and
//! receiving cloud nodes:
//! - [`custody`]: Ed25519 custody receipt signing ([`CustodyAuthority`]) and
//!   tier-separated eviction verification ([`CustodyTrustPolicy`]).
//! - [`receiver`]: Atomic deduplicating, gap-tracking receiver state machine
//!   ([`EdgeStreamStore`], [`InMemoryEdgeStore`], [`EdgeReceiver`]).
//! - [`durable_store`]: Durable [`RedDBRuntime`]-backed stream store and
//!   persisted Ed25519 cloud authority ([`RedDbEdgeStore`]).
//! - [`uploader`]: Resumable bounded uploader ([`EdgeUploader`]), Step 9
//!   redundant gateway cluster ([`RedundantGatewayCluster`]), and Step 9
//!   non-authorizing mesh peer relay ([`MeshPeerRelay`]).
//! - [`http_coordinator`]: Live HTTP multi-node gateway quorum coordinator
//!   ([`LiveGatewayCoordinator`]), non-evicting peer relay ([`LivePeerRelay`]),
//!   and server role configuration ([`EdgeSyncServerConfig`]).

pub mod custody;
pub mod durable_store;
pub mod http_coordinator;
pub mod receiver;
pub mod uploader;

#[cfg(test)]
mod tests;

pub use custody::{
    CustodyAuthority, CustodyTrustPolicy, EdgeCustodyError, ED25519_SIGNATURE_BYTES,
};
pub use durable_store::{
    RedDbEdgeStore, EDGE_AUTHORITY_COLLECTION, EDGE_SAMPLES_COLLECTION, EDGE_STREAM_META_COLLECTION,
};
#[cfg(not(target_family = "wasm"))]
pub(crate) use http_coordinator::apply_edge_sync_config_from_env;
pub use http_coordinator::{
    EdgeCoordinatorError, EdgeHttpReply, EdgeNodeRole, EdgeSyncServerConfig, EdgeSyncService,
    HttpEdgeClient, LiveGatewayCoordinator, LiveGatewayDrainOutcome, LiveGatewayIngestOutcome,
    LivePeerRelay, LiveRelayAcceptOutcome, LiveRelayDrainOutcome, DEFAULT_EDGE_DRAIN_BATCH_RECORDS,
    DEFAULT_EDGE_GATEWAY_MIN_QUORUM, DEFAULT_EDGE_HTTP_TIMEOUT_MS, DEFAULT_EDGE_RELAY_MAX_BUFFERED,
    EDGE_HTTP_TIMEOUT_MS_MAX, EDGE_HTTP_TIMEOUT_MS_MIN,
};
pub use receiver::{
    CommitBatchOutcome, EdgeReceiver, EdgeReceiverError, EdgeStreamStore, InMemoryEdgeStore,
    IngestOutcome, StreamStoreSnapshot, EDGE_OUT_OF_ORDER_WINDOW_MAX, EDGE_PENDING_GAPS_MAX,
};
pub use uploader::{
    DirectReceiverTransport, EdgeSyncTransport, EdgeUploadError, EdgeUploader, GatewayDrainOutcome,
    GatewayIngestOutcome, MeshPeerRelay, RedundantGatewayCluster, RedundantGatewayTransport,
    RelayAcceptOutcome, SyncCatchupOutcome, SyncRoundOutcome, EDGE_RELAY_MAX_HOPS,
};
