//! ADR 0046 / ADR 0089 edge synchronization engine.
//!
//! Provides the core server and device synchronization primitives shared across
//! offline devices, optional redundant gateways, forwarding mesh peers, and
//! receiving cloud nodes:
//! - [`custody`]: Ed25519 custody receipt signing ([`CustodyAuthority`]) and
//!   tier-separated eviction verification ([`CustodyTrustPolicy`]).
//! - [`receiver`]: Atomic deduplicating, gap-tracking receiver state machine
//!   ([`EdgeStreamStore`], [`InMemoryEdgeStore`], [`EdgeReceiver`]).
//! - [`uploader`]: Resumable bounded uploader ([`EdgeUploader`]), Step 9
//!   redundant gateway cluster ([`RedundantGatewayCluster`]), and Step 9
//!   non-authorizing mesh peer relay ([`MeshPeerRelay`]).

pub mod custody;
pub mod receiver;
pub mod uploader;

#[cfg(test)]
mod tests;

pub use custody::{
    CustodyAuthority, CustodyTrustPolicy, EdgeCustodyError, ED25519_SIGNATURE_BYTES,
};
pub use receiver::{
    CommitBatchOutcome, EdgeReceiver, EdgeReceiverError, EdgeStreamStore, InMemoryEdgeStore,
    IngestOutcome, StreamStoreSnapshot, EDGE_OUT_OF_ORDER_WINDOW_MAX, EDGE_PENDING_GAPS_MAX,
};
pub use uploader::{
    DirectReceiverTransport, EdgeSyncTransport, EdgeUploadError, EdgeUploader, GatewayDrainOutcome,
    GatewayIngestOutcome, MeshPeerRelay, RedundantGatewayCluster, RedundantGatewayTransport,
    RelayAcceptOutcome, SyncCatchupOutcome, SyncRoundOutcome,
};
