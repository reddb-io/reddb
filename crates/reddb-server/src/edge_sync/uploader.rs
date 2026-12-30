use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use reddb_file::edge_journal::{EdgeJournal, EdgeJournalError, EdgeJournalStats, ReclaimOutcome};
use reddb_file::VfsFile;
use reddb_wire::edge_sync::{
    CustodyReceipt, CustodyTier, EdgeSyncError, GapRange, RelayEnvelope, RelayStatus, SampleRecord,
    StreamIdentity, StreamStatus, SyncBatch, EDGE_BATCH_RECORDS_MAX,
};

use crate::edge_sync::custody::{
    validate_edge_identifier, CustodyAuthority, CustodyTrustPolicy, EdgeCustodyError,
};
use crate::edge_sync::receiver::{
    EdgeReceiver, EdgeReceiverError, EdgeStreamStore, InMemoryEdgeStore, IngestOutcome,
};

/// Maximum number of mesh peer relay hops permitted before an incoming
/// [`RelayEnvelope`] is rejected to prevent forwarding loops.
pub const EDGE_RELAY_MAX_HOPS: u8 = 8;

const _: () = {
    assert!(EDGE_RELAY_MAX_HOPS >= 1);
};

#[derive(Debug)]
pub enum EdgeUploadError {
    Journal(EdgeJournalError),
    Wire(EdgeSyncError),
    Custody(EdgeCustodyError),
    Receiver(EdgeReceiverError),
    Transport {
        reason: String,
    },
    GatewayQuorumUnavailable {
        acked_replicas: usize,
        required_replicas: usize,
    },
    RelayHopLimitExceeded {
        hop_count: u8,
        max_hops: u8,
    },
    InvalidConfig {
        reason: &'static str,
    },
}

impl fmt::Display for EdgeUploadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Journal(err) => write!(f, "edge uploader journal error: {err}"),
            Self::Wire(err) => write!(f, "edge uploader wire error: {err}"),
            Self::Custody(err) => write!(f, "edge uploader custody error: {err}"),
            Self::Receiver(err) => write!(f, "edge uploader receiver error: {err}"),
            Self::Transport { reason } => write!(f, "edge sync transport error: {reason}"),
            Self::GatewayQuorumUnavailable {
                acked_replicas,
                required_replicas,
            } => write!(
                f,
                "redundant gateway quorum unavailable: {acked_replicas}/{required_replicas} \
                 durable replicas confirmed"
            ),
            Self::RelayHopLimitExceeded {
                hop_count,
                max_hops,
            } => write!(
                f,
                "mesh peer relay hop limit exceeded: hop_count {hop_count} >= max {max_hops}"
            ),
            Self::InvalidConfig { reason } => {
                write!(f, "invalid edge sync configuration: {reason}")
            }
        }
    }
}

impl std::error::Error for EdgeUploadError {}

impl From<EdgeJournalError> for EdgeUploadError {
    fn from(err: EdgeJournalError) -> Self {
        Self::Journal(err)
    }
}

impl From<EdgeSyncError> for EdgeUploadError {
    fn from(err: EdgeSyncError) -> Self {
        Self::Wire(err)
    }
}

impl From<EdgeCustodyError> for EdgeUploadError {
    fn from(err: EdgeCustodyError) -> Self {
        Self::Custody(err)
    }
}

impl From<EdgeReceiverError> for EdgeUploadError {
    fn from(err: EdgeReceiverError) -> Self {
        Self::Receiver(err)
    }
}

pub trait EdgeSyncTransport {
    fn fetch_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeUploadError>;

    fn upload_batch(&self, batch: SyncBatch) -> Result<CustodyReceipt, EdgeUploadError>;
}

#[derive(Debug)]
pub struct DirectReceiverTransport<S: EdgeStreamStore> {
    receiver: Arc<EdgeReceiver<S>>,
    caller_tenant: String,
    clock_ms: Arc<AtomicU64>,
}

impl<S: EdgeStreamStore> DirectReceiverTransport<S> {
    pub fn new(
        receiver: Arc<EdgeReceiver<S>>,
        caller_tenant: impl Into<String>,
        initial_time_ms: u64,
    ) -> Self {
        Self {
            receiver,
            caller_tenant: caller_tenant.into(),
            clock_ms: Arc::new(AtomicU64::new(initial_time_ms)),
        }
    }

    fn tick_ms(&self) -> u64 {
        self.clock_ms.fetch_add(1, Ordering::Relaxed)
    }
}

impl<S: EdgeStreamStore> EdgeSyncTransport for DirectReceiverTransport<S> {
    fn fetch_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeUploadError> {
        Ok(self.receiver.stream_status(&self.caller_tenant, stream)?)
    }

    fn upload_batch(&self, batch: SyncBatch) -> Result<CustodyReceipt, EdgeUploadError> {
        let outcome = self
            .receiver
            .ingest_batch(&self.caller_tenant, &batch, self.tick_ms())?;
        Ok(outcome.receipt)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRoundOutcome {
    pub uploaded_records: usize,
    pub receipt: Option<CustodyReceipt>,
    pub reclaim: Option<ReclaimOutcome>,
    pub caught_up: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncCatchupOutcome {
    pub rounds_executed: usize,
    pub uploaded_records_total: usize,
    pub reclaimed_segments_total: u32,
    pub reclaimed_bytes_total: u64,
    pub last_receipt: Option<CustodyReceipt>,
    pub caught_up: bool,
}

pub struct EdgeUploader<F: VfsFile, T: EdgeSyncTransport> {
    journal: EdgeJournal<F>,
    stream: StreamIdentity,
    trust: CustodyTrustPolicy,
    transport: T,
    batch_records_max: usize,
    batch_bytes_max: usize,
}

impl<F: VfsFile, T: EdgeSyncTransport> EdgeUploader<F, T> {
    pub fn new(
        journal: EdgeJournal<F>,
        stream: StreamIdentity,
        trust: CustodyTrustPolicy,
        transport: T,
        batch_records_max: usize,
        batch_bytes_max: usize,
    ) -> Result<Self, EdgeUploadError> {
        stream.validate()?;
        let journal_generation = journal.stats().generation;
        if journal_generation != stream.generation {
            return Err(EdgeUploadError::Custody(
                EdgeCustodyError::StaleGeneration {
                    expected: stream.generation,
                    received: journal_generation,
                },
            ));
        }
        if batch_records_max == 0 || batch_records_max > EDGE_BATCH_RECORDS_MAX {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "batch_records_max must be in 1..=EDGE_BATCH_RECORDS_MAX",
            });
        }
        if batch_bytes_max == 0 {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "batch_bytes_max must be >= 1",
            });
        }
        Ok(Self {
            journal,
            stream,
            trust,
            transport,
            batch_records_max,
            batch_bytes_max,
        })
    }

    pub const fn journal(&self) -> &EdgeJournal<F> {
        &self.journal
    }

    pub fn journal_mut(&mut self) -> &mut EdgeJournal<F> {
        &mut self.journal
    }

    pub const fn stream(&self) -> &StreamIdentity {
        &self.stream
    }

    pub const fn trust(&self) -> &CustodyTrustPolicy {
        &self.trust
    }

    pub const fn transport(&self) -> &T {
        &self.transport
    }

    pub fn into_journal(self) -> EdgeJournal<F> {
        self.journal
    }

    pub fn sync_once(&mut self) -> Result<SyncRoundOutcome, EdgeUploadError> {
        let status = self.transport.fetch_status(&self.stream)?;
        status.validate()?;
        if status.stream != self.stream {
            return Err(EdgeUploadError::Custody(EdgeCustodyError::StreamMismatch {
                expected: self.stream.clone(),
                received: status.stream,
            }));
        }

        let stats = self.journal.stats();
        let Some((resume_after_seq, read_limit)) =
            choose_resume_plan(stats, status.last_contiguous_seq, self.batch_records_max)
        else {
            return Ok(SyncRoundOutcome {
                uploaded_records: 0,
                receipt: None,
                reclaim: None,
                caught_up: true,
            });
        };

        let journal_samples =
            self.journal
                .read_batch(resume_after_seq, read_limit, self.batch_bytes_max)?;
        if journal_samples.is_empty() {
            let caught_up = stats.unacked_sample_count == 0 && stats.active_segments == 0;
            return Ok(SyncRoundOutcome {
                uploaded_records: 0,
                receipt: None,
                reclaim: None,
                caught_up,
            });
        }

        let mut records = Vec::with_capacity(journal_samples.len());
        for sample in journal_samples {
            if sample.generation != self.stream.generation {
                return Err(EdgeUploadError::Custody(
                    EdgeCustodyError::StaleGeneration {
                        expected: self.stream.generation,
                        received: sample.generation,
                    },
                ));
            }
            records.push(SampleRecord::new(
                sample.sequence,
                sample.event_time_ns,
                sample.payload,
            )?);
        }
        let uploaded_records = records.len();
        let batch = SyncBatch::new(self.stream.clone(), records)?;

        let receipt = self.transport.upload_batch(batch)?;
        self.trust.verify_for_eviction(&receipt, &self.stream)?;

        let custody_is_gateway = receipt.payload.custody_tier == CustodyTier::RedundantGateway;
        let reclaim = self.journal.apply_custody_receipt_with_tier(
            receipt.payload.stream.generation,
            receipt.payload.contiguous_seq,
            custody_is_gateway,
            true,
        )?;

        let stats_after = self.journal.stats();
        let caught_up = stats_after.unacked_sample_count == 0 && stats_after.active_segments == 0;
        Ok(SyncRoundOutcome {
            uploaded_records,
            receipt: Some(receipt),
            reclaim: Some(reclaim),
            caught_up,
        })
    }

    pub fn sync_until_caught_up(
        &mut self,
        rounds_max: usize,
    ) -> Result<SyncCatchupOutcome, EdgeUploadError> {
        let mut rounds_executed = 0usize;
        let mut uploaded_records_total = 0usize;
        let mut reclaimed_segments_total = 0u32;
        let mut reclaimed_bytes_total = 0u64;
        let mut last_receipt = None;
        let mut caught_up = false;

        for _ in 0..rounds_max {
            let round = self.sync_once()?;
            rounds_executed += 1;
            uploaded_records_total += round.uploaded_records;
            if let Some(reclaim) = round.reclaim {
                reclaimed_segments_total =
                    reclaimed_segments_total.saturating_add(reclaim.reclaimed_segments);
                reclaimed_bytes_total =
                    reclaimed_bytes_total.saturating_add(reclaim.reclaimed_bytes);
            }
            if round.receipt.is_some() {
                last_receipt = round.receipt;
            }
            caught_up = round.caught_up;
            if caught_up || round.uploaded_records == 0 {
                break;
            }
        }

        Ok(SyncCatchupOutcome {
            rounds_executed,
            uploaded_records_total,
            reclaimed_segments_total,
            reclaimed_bytes_total,
            last_receipt,
            caught_up,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayIngestOutcome {
    pub acked_replicas: usize,
    pub durable_replica_count: u16,
    pub contiguous_seq: u64,
    pub known_gaps: Vec<GapRange>,
    pub receipt: CustodyReceipt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayDrainOutcome {
    pub forwarded_records: usize,
    pub cloud_receipt: Option<CustodyReceipt>,
    pub reclaimed_replica_records: usize,
}

#[derive(Debug)]
pub struct RedundantGatewayCluster {
    replicas: Vec<InMemoryEdgeStore>,
    min_quorum_replicas: usize,
    gateway_authority: CustodyAuthority,
    cloud_trust: CustodyTrustPolicy,
    cloud_acked_seq: Mutex<BTreeMap<StreamIdentity, u64>>,
}

impl RedundantGatewayCluster {
    pub fn new(
        replicas: Vec<InMemoryEdgeStore>,
        min_quorum_replicas: usize,
        gateway_authority: CustodyAuthority,
        cloud_trust: CustodyTrustPolicy,
    ) -> Result<Self, EdgeUploadError> {
        if gateway_authority.custody_tier() != CustodyTier::RedundantGateway {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "gateway_authority must use CustodyTier::RedundantGateway",
            });
        }
        if min_quorum_replicas < 2 {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "redundant gateway requires min_quorum_replicas >= 2",
            });
        }
        if replicas.len() < min_quorum_replicas {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "gateway replica count must be >= min_quorum_replicas",
            });
        }
        if cloud_trust.allow_gateway_custody() {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "gateway upstream cloud_trust must require CustodyTier::Cloud",
            });
        }
        Ok(Self {
            replicas,
            min_quorum_replicas,
            gateway_authority,
            cloud_trust,
            cloud_acked_seq: Mutex::new(BTreeMap::new()),
        })
    }

    pub const fn authority(&self) -> &CustodyAuthority {
        &self.gateway_authority
    }

    pub fn replica_count(&self) -> usize {
        self.replicas.len()
    }

    pub fn replica(&self, index: usize) -> Option<&InMemoryEdgeStore> {
        self.replicas.get(index)
    }

    pub fn set_replica_offline(&self, index: usize, offline: bool) -> Result<(), EdgeUploadError> {
        let replica = self
            .replicas
            .get(index)
            .ok_or(EdgeUploadError::InvalidConfig {
                reason: "gateway replica index out of range",
            })?;
        replica.set_offline(offline);
        Ok(())
    }

    pub fn cloud_acked_seq(&self, stream: &StreamIdentity) -> u64 {
        let guard = self
            .cloud_acked_seq
            .lock()
            .expect("invariant: gateway cloud_acked_seq mutex not poisoned");
        guard.get(stream).copied().unwrap_or(0)
    }

    pub fn stream_status(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
    ) -> Result<StreamStatus, EdgeUploadError> {
        stream.validate()?;
        if stream.tenant != caller_tenant {
            return Err(EdgeUploadError::Receiver(
                EdgeReceiverError::TenantMismatch {
                    caller_tenant: caller_tenant.to_string(),
                    stream_tenant: stream.tenant.clone(),
                },
            ));
        }

        let mut statuses = Vec::new();
        for replica in &self.replicas {
            match replica.stream_status(stream) {
                Ok(status) => statuses.push(status),
                Err(EdgeReceiverError::StoreUnavailable { .. }) => {}
                Err(other) => return Err(other.into()),
            }
        }
        if statuses.len() < self.min_quorum_replicas {
            return Err(EdgeUploadError::GatewayQuorumUnavailable {
                acked_replicas: statuses.len(),
                required_replicas: self.min_quorum_replicas,
            });
        }

        statuses.sort_by(|a, b| b.last_contiguous_seq.cmp(&a.last_contiguous_seq));
        let quorum_status = &statuses[self.min_quorum_replicas - 1];
        let last_contact_ms = statuses
            .iter()
            .map(|status| status.last_contact_ms)
            .max()
            .unwrap_or(0);
        Ok(StreamStatus {
            stream: stream.clone(),
            last_contiguous_seq: quorum_status.last_contiguous_seq,
            last_contact_ms,
            known_gaps: quorum_status.known_gaps.clone(),
            read_only: true,
        })
    }

    pub fn ingest_batch(
        &self,
        caller_tenant: &str,
        batch: &SyncBatch,
        now_ms: u64,
    ) -> Result<GatewayIngestOutcome, EdgeUploadError> {
        batch.validate()?;
        if batch.stream.tenant != caller_tenant {
            return Err(EdgeUploadError::Receiver(
                EdgeReceiverError::TenantMismatch {
                    caller_tenant: caller_tenant.to_string(),
                    stream_tenant: batch.stream.tenant.clone(),
                },
            ));
        }

        let online_replicas = self.replicas.iter().filter(|r| !r.is_offline()).count();
        if online_replicas < self.min_quorum_replicas {
            return Err(EdgeUploadError::GatewayQuorumUnavailable {
                acked_replicas: online_replicas,
                required_replicas: self.min_quorum_replicas,
            });
        }

        let mut acked = Vec::with_capacity(self.replicas.len());
        for replica in &self.replicas {
            match replica.commit_batch(&batch.stream, &batch.records, now_ms) {
                Ok(outcome) => acked.push(outcome),
                Err(EdgeReceiverError::StoreUnavailable { .. }) => {}
                Err(fatal) => return Err(fatal.into()),
            }
        }
        if acked.len() < self.min_quorum_replicas {
            return Err(EdgeUploadError::GatewayQuorumUnavailable {
                acked_replicas: acked.len(),
                required_replicas: self.min_quorum_replicas,
            });
        }

        acked.sort_by(|a, b| b.contiguous_seq.cmp(&a.contiguous_seq));
        let quorum_outcome = &acked[self.min_quorum_replicas - 1];
        let quorum_contiguous_seq = quorum_outcome.contiguous_seq;
        let known_gaps = quorum_outcome.known_gaps.clone();
        let durable_count = acked
            .iter()
            .filter(|outcome| outcome.contiguous_seq >= quorum_contiguous_seq)
            .count();
        assert!(
            durable_count >= self.min_quorum_replicas && durable_count >= 2,
            "invariant: quorum contiguous_seq backed by at least 2 durable replicas"
        );
        let durable_replica_count =
            u16::try_from(durable_count).map_err(|_| EdgeUploadError::InvalidConfig {
                reason: "durable_replica_count exceeded u16::MAX",
            })?;

        let receipt = self.gateway_authority.sign_receipt(
            batch.stream.clone(),
            quorum_contiguous_seq,
            durable_replica_count,
            now_ms,
        )?;
        Ok(GatewayIngestOutcome {
            acked_replicas: acked.len(),
            durable_replica_count,
            contiguous_seq: quorum_contiguous_seq,
            known_gaps,
            receipt,
        })
    }

    pub fn drain_to_cloud<S: EdgeStreamStore>(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
        cloud_receiver: &EdgeReceiver<S>,
        batch_records_max: usize,
        now_ms: u64,
    ) -> Result<GatewayDrainOutcome, EdgeUploadError> {
        stream.validate()?;
        if stream.tenant != caller_tenant {
            return Err(EdgeUploadError::Receiver(
                EdgeReceiverError::TenantMismatch {
                    caller_tenant: caller_tenant.to_string(),
                    stream_tenant: stream.tenant.clone(),
                },
            ));
        }
        if batch_records_max == 0 || batch_records_max > EDGE_BATCH_RECORDS_MAX {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "batch_records_max must be in 1..=EDGE_BATCH_RECORDS_MAX",
            });
        }

        let already_acked = self.cloud_acked_seq(stream);
        let pending = self.collect_surviving_samples(stream, already_acked)?;
        if pending.is_empty() {
            return Ok(GatewayDrainOutcome {
                forwarded_records: 0,
                cloud_receipt: None,
                reclaimed_replica_records: 0,
            });
        }

        let mut forwarded_records = 0usize;
        let mut reclaimed_replica_records = 0usize;
        let mut last_cloud_receipt = None;

        for (chunk_idx, chunk) in pending.chunks(batch_records_max).enumerate() {
            let chunk_time = now_ms.saturating_add(u64::try_from(chunk_idx).unwrap_or(u64::MAX));
            let batch = SyncBatch::new(stream.clone(), chunk.to_vec())?;
            let ingest = cloud_receiver.ingest_batch(caller_tenant, &batch, chunk_time)?;
            self.cloud_trust
                .verify_for_eviction(&ingest.receipt, stream)?;
            assert_eq!(
                ingest.receipt.payload.custody_tier,
                CustodyTier::Cloud,
                "invariant: gateway backlog reclamation requires CustodyTier::Cloud"
            );

            forwarded_records += chunk.len();
            let acked_seq = ingest.receipt.payload.contiguous_seq;
            self.record_cloud_ack(stream, acked_seq);
            for replica in &self.replicas {
                reclaimed_replica_records += replica.reclaim_payloads_through(stream, acked_seq);
            }
            last_cloud_receipt = Some(ingest.receipt);
        }

        Ok(GatewayDrainOutcome {
            forwarded_records,
            cloud_receipt: last_cloud_receipt,
            reclaimed_replica_records,
        })
    }

    fn collect_surviving_samples(
        &self,
        stream: &StreamIdentity,
        after_seq: u64,
    ) -> Result<Vec<SampleRecord>, EdgeUploadError> {
        let mut merged: BTreeMap<u64, SampleRecord> = BTreeMap::new();
        for replica in &self.replicas {
            if replica.is_offline() {
                continue;
            }
            for sample in replica.committed_samples(stream) {
                if sample.sequence <= after_seq {
                    continue;
                }
                if let Some(existing) = merged.get(&sample.sequence) {
                    if existing.payload_blake3 != sample.payload_blake3 {
                        return Err(EdgeUploadError::Receiver(
                            EdgeReceiverError::ConflictingPayload {
                                sequence: sample.sequence,
                                expected_blake3: existing.payload_blake3,
                                received_blake3: sample.payload_blake3,
                            },
                        ));
                    }
                } else {
                    merged.insert(sample.sequence, sample);
                }
            }
        }
        Ok(merged.into_values().collect())
    }

    fn record_cloud_ack(&self, stream: &StreamIdentity, contiguous_seq: u64) {
        let mut guard = self
            .cloud_acked_seq
            .lock()
            .expect("invariant: gateway cloud_acked_seq mutex not poisoned");
        let entry = guard.entry(stream.clone()).or_insert(0);
        if contiguous_seq > *entry {
            *entry = contiguous_seq;
        }
    }
}

#[derive(Debug)]
pub struct RedundantGatewayTransport {
    gateway: Arc<RedundantGatewayCluster>,
    caller_tenant: String,
    clock_ms: Arc<AtomicU64>,
}

impl RedundantGatewayTransport {
    pub fn new(
        gateway: Arc<RedundantGatewayCluster>,
        caller_tenant: impl Into<String>,
        initial_time_ms: u64,
    ) -> Self {
        Self {
            gateway,
            caller_tenant: caller_tenant.into(),
            clock_ms: Arc::new(AtomicU64::new(initial_time_ms)),
        }
    }

    fn tick_ms(&self) -> u64 {
        self.clock_ms.fetch_add(1, Ordering::Relaxed)
    }
}

impl EdgeSyncTransport for RedundantGatewayTransport {
    fn fetch_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeUploadError> {
        self.gateway.stream_status(&self.caller_tenant, stream)
    }

    fn upload_batch(&self, batch: SyncBatch) -> Result<CustodyReceipt, EdgeUploadError> {
        let outcome = self
            .gateway
            .ingest_batch(&self.caller_tenant, &batch, self.tick_ms())?;
        Ok(outcome.receipt)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayAcceptOutcome {
    pub relay_peer_id: String,
    pub status: RelayStatus,
    pub buffered_batches: usize,
}

impl RelayAcceptOutcome {
    pub const fn authorizes_eviction(&self) -> bool {
        self.status.authorizes_eviction()
    }
}

#[derive(Debug)]
pub struct MeshPeerRelay {
    relay_peer_id: String,
    hop_count: u8,
    max_buffered_batches: usize,
    buffered: Mutex<VecDeque<RelayEnvelope>>,
}

impl MeshPeerRelay {
    pub fn new(
        relay_peer_id: impl Into<String>,
        hop_count: u8,
        max_buffered_batches: usize,
    ) -> Result<Self, EdgeUploadError> {
        let relay_peer_id = relay_peer_id.into();
        validate_edge_identifier("relay_peer_id", &relay_peer_id)?;
        if max_buffered_batches == 0 {
            return Err(EdgeUploadError::InvalidConfig {
                reason: "max_buffered_batches must be >= 1",
            });
        }
        Ok(Self {
            relay_peer_id,
            hop_count,
            max_buffered_batches,
            buffered: Mutex::new(VecDeque::new()),
        })
    }

    pub fn relay_peer_id(&self) -> &str {
        &self.relay_peer_id
    }

    pub fn buffered_count(&self) -> usize {
        self.buffered
            .lock()
            .expect("invariant: mesh peer relay mutex not poisoned")
            .len()
    }

    pub fn accept_batch(&self, batch: SyncBatch) -> Result<RelayAcceptOutcome, EdgeUploadError> {
        let envelope = RelayEnvelope::new(self.relay_peer_id.clone(), self.hop_count, batch)?;
        self.buffer_envelope(envelope)
    }

    /// Accept and buffer a peer-forwarded [`RelayEnvelope`], rejecting any
    /// eviction-authorizing status or hop count at or above
    /// [`EDGE_RELAY_MAX_HOPS`], and re-wrapping it with `self.relay_peer_id`
    /// and `hop_count = envelope.hop_count + 1`.
    pub fn accept_relayed_envelope(
        &self,
        envelope: &RelayEnvelope,
    ) -> Result<RelayAcceptOutcome, EdgeUploadError> {
        envelope.validate()?;
        if envelope.authorizes_eviction() {
            return Err(EdgeUploadError::Wire(EdgeSyncError::InvalidRelayStatus {
                raw: envelope.status.as_wire_str().to_string(),
            }));
        }
        if envelope.hop_count >= EDGE_RELAY_MAX_HOPS {
            return Err(EdgeUploadError::RelayHopLimitExceeded {
                hop_count: envelope.hop_count,
                max_hops: EDGE_RELAY_MAX_HOPS,
            });
        }
        let next_hop_count =
            envelope
                .hop_count
                .checked_add(1)
                .ok_or(EdgeUploadError::RelayHopLimitExceeded {
                    hop_count: envelope.hop_count,
                    max_hops: EDGE_RELAY_MAX_HOPS,
                })?;
        let rewrapped = RelayEnvelope::new(
            self.relay_peer_id.clone(),
            next_hop_count,
            envelope.batch.clone(),
        )?;
        self.buffer_envelope(rewrapped)
    }

    fn buffer_envelope(
        &self,
        envelope: RelayEnvelope,
    ) -> Result<RelayAcceptOutcome, EdgeUploadError> {
        assert!(
            !envelope.authorizes_eviction(),
            "invariant: mesh peer relay envelopes never authorize eviction"
        );
        let status = envelope.status;
        let mut guard = self
            .buffered
            .lock()
            .expect("invariant: mesh peer relay mutex not poisoned");
        if guard.len() >= self.max_buffered_batches {
            return Err(EdgeUploadError::Transport {
                reason: "mesh peer relay buffer is full".to_string(),
            });
        }
        guard.push_back(envelope);
        Ok(RelayAcceptOutcome {
            relay_peer_id: self.relay_peer_id.clone(),
            status,
            buffered_batches: guard.len(),
        })
    }

    /// Forward buffered [`RelayEnvelope`]s matching `stream_filter` (or all
    /// buffered envelopes when `None`) by invoking `forward_fn`, popping each
    /// matching envelope ONLY after `forward_fn(&envelope)` succeeds.
    pub fn forward_matching_with<F>(
        &self,
        stream_filter: Option<&StreamIdentity>,
        mut forward_fn: F,
    ) -> Result<usize, EdgeUploadError>
    where
        F: FnMut(&RelayEnvelope) -> Result<(), EdgeUploadError>,
    {
        if let Some(target) = stream_filter {
            target.validate()?;
        }
        let mut forwarded = 0usize;
        loop {
            let next_envelope = {
                let guard = self
                    .buffered
                    .lock()
                    .expect("invariant: mesh peer relay mutex not poisoned");
                guard
                    .iter()
                    .find(|env| stream_filter.is_none_or(|target| &env.batch.stream == target))
                    .cloned()
            };
            let Some(envelope) = next_envelope else {
                return Ok(forwarded);
            };
            envelope.validate()?;
            assert!(
                !envelope.authorizes_eviction(),
                "invariant: relay envelope never authorizes eviction"
            );
            forward_fn(&envelope)?;
            let mut guard = self
                .buffered
                .lock()
                .expect("invariant: mesh peer relay mutex not poisoned");
            if let Some(pos) = guard.iter().position(|item| item == &envelope) {
                let removed = guard.remove(pos);
                assert!(
                    removed.is_some(),
                    "invariant: matched buffered envelope still present after delivery"
                );
            }
            forwarded = forwarded.saturating_add(1);
        }
    }

    pub fn forward_to_cloud<S: EdgeStreamStore>(
        &self,
        caller_tenant: &str,
        receiver: &EdgeReceiver<S>,
        now_ms: u64,
    ) -> Result<Vec<IngestOutcome>, EdgeUploadError> {
        let mut outcomes = Vec::new();
        let mut idx = 0u64;
        while let Some(envelope) = self.peek_front() {
            let outcome =
                receiver.ingest_relayed(caller_tenant, &envelope, now_ms.saturating_add(idx))?;
            self.pop_front_after_delivery();
            outcomes.push(outcome);
            idx = idx.saturating_add(1);
        }
        Ok(outcomes)
    }

    pub fn forward_to_gateway(
        &self,
        caller_tenant: &str,
        gateway: &RedundantGatewayCluster,
        now_ms: u64,
    ) -> Result<Vec<GatewayIngestOutcome>, EdgeUploadError> {
        let mut outcomes = Vec::new();
        let mut idx = 0u64;
        while let Some(envelope) = self.peek_front() {
            envelope.validate()?;
            assert!(
                !envelope.authorizes_eviction(),
                "invariant: relay envelope never authorizes eviction"
            );
            let outcome =
                gateway.ingest_batch(caller_tenant, &envelope.batch, now_ms.saturating_add(idx))?;
            self.pop_front_after_delivery();
            outcomes.push(outcome);
            idx = idx.saturating_add(1);
        }
        Ok(outcomes)
    }

    fn peek_front(&self) -> Option<RelayEnvelope> {
        self.buffered
            .lock()
            .expect("invariant: mesh peer relay mutex not poisoned")
            .front()
            .cloned()
    }

    fn pop_front_after_delivery(&self) {
        let popped = self
            .buffered
            .lock()
            .expect("invariant: mesh peer relay mutex not poisoned")
            .pop_front();
        assert!(
            popped.is_some(),
            "invariant: buffered front envelope still present after delivery"
        );
    }
}

fn choose_resume_plan(
    stats: EdgeJournalStats,
    remote_contiguous_seq: u64,
    batch_records_max: usize,
) -> Option<(u64, usize)> {
    assert!(
        stats.next_seq >= 1,
        "invariant: journal next_seq is always >= 1"
    );
    let local_receipt_seq = stats.durable_receipt_seq;
    let local_max_seq = stats.next_seq - 1;

    if remote_contiguous_seq > local_receipt_seq && remote_contiguous_seq < local_max_seq {
        Some((remote_contiguous_seq, batch_records_max))
    } else if local_receipt_seq < local_max_seq {
        Some((local_receipt_seq, batch_records_max))
    } else if stats.active_segments > 0 {
        Some((0, 1))
    } else {
        None
    }
}
