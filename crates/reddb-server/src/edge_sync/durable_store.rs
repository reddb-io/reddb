//! Durable RedDB-backed [`EdgeStreamStore`] and persisted Ed25519
//! [`CustodyAuthority`] for ADR 0089 Step 8.
//!
//! Persists all cloud-side edge synchronization state inside internal
//! `red.edge.*` KV system collections backed by [`RedDBRuntime`]:
//! - [`EDGE_STREAM_META_COLLECTION`]: per-stream `(contiguous_seq,
//!   out_of_order, last_contact_ms)` encoded deterministically under a
//!   collision-free canonical stream key.
//! - [`EDGE_SAMPLES_COLLECTION`]: immutable per-`(stream, sequence)` records
//!   storing `event_time_ns`, `payload_blake3`, and raw `payload` bytes.
//! - [`EDGE_AUTHORITY_COLLECTION`]: server-owned Ed25519 signing seed plus
//!   `authority_id` and `key_id` so the cloud verifying key remains identical
//!   across process restarts and crashes.
//!
//! # Back-of-the-envelope performance sketch (`STYLE.md` §6)
//! - Steady-state `commit_batch` of `N` records (`1 <= N <= 4096`): `O(N)`
//!   keyed dedup lookups for already-persisted sequences, followed by ONE
//!   atomic [`BatchTransaction`] committing all newly accepted samples plus the
//!   updated stream metadata in a single WAL batch (1 fsync per batch, never
//!   per sample).
//! - Paginated `committed_samples_checked(stream, after_seq, limit)` reads ONLY
//!   `O(limit)` keyed sample entries using the stream's persisted sequence set
//!   `(1..=contiguous_seq) U out_of_order`, avoiding full-collection scans.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use ed25519_dalek::SigningKey;
use reddb_types::encoding::hex;
use reddb_types::Value;
use reddb_wire::edge_sync::{
    CustodyTier, EdgeSyncError, GapRange, SampleRecord, StreamIdentity, StreamStatus,
    EDGE_BATCH_RECORDS_MAX, EDGE_ID_LEN_MAX, EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
};

use crate::api::{RedDBError, RedDBResult};
use crate::catalog::{CollectionModel, SchemaMode, VectorIndexStrategy};
use crate::crypto::os_random;
use crate::edge_sync::custody::{validate_edge_identifier, CustodyAuthority};
use crate::edge_sync::receiver::{
    CommitBatchOutcome, EdgeReceiverError, EdgeStreamStore, StreamStoreSnapshot,
    EDGE_OUT_OF_ORDER_WINDOW_MAX, EDGE_PENDING_GAPS_MAX,
};
use crate::physical::{CollectionContract, ContractOrigin};
use crate::runtime::batch_insert::BatchTransaction;
use crate::runtime::ddl::polymorphic_resolver;
use crate::runtime::execution_context::{
    clear_current_auth_identity, clear_current_tenant, current_auth_identity,
    current_auth_principal, current_tenant, set_anonymous_request, set_current_auth_principal,
    set_current_tenant,
};
use crate::runtime::impl_kv::KvAtomicOps;
use crate::runtime::RedDBRuntime;

/// Internal KV system collection storing per-stream sync watermarks and
/// bounded out-of-order sequence sets.
pub const EDGE_STREAM_META_COLLECTION: &str = "red.edge.stream_meta";

/// Internal KV system collection storing immutable committed sample records.
pub const EDGE_SAMPLES_COLLECTION: &str = "red.edge.samples";

/// Internal KV system collection persisting the server's Ed25519 cloud custody
/// authority across restarts.
pub const EDGE_AUTHORITY_COLLECTION: &str = "red.edge.authority";

const EDGE_AUTHORITY_KEY: &str = "cloud.v1";
const EDGE_GATEWAY_AUTHORITY_KEY: &str = "gateway.v1";
const DEFAULT_CLOUD_AUTHORITY_ID: &str = "cloud-reddb";
const CLOUD_KEY_ID_PREFIX: &str = "cloud-k-";
const GATEWAY_KEY_ID_PREFIX: &str = "gw-k-";

const STREAM_META_MAGIC: [u8; 4] = *b"RDEM";
const STREAM_META_VERSION: u16 = 1;
const SAMPLE_RECORD_MAGIC: [u8; 4] = *b"RDES";
const SAMPLE_RECORD_VERSION: u16 = 1;
const SAMPLE_TOMBSTONE_MAGIC: [u8; 4] = *b"RDED";
const SAMPLE_TOMBSTONE_VERSION: u16 = 1;
const SAMPLE_TOMBSTONE_BYTES: usize = 4 + 2 + 8 + 32;
const CLOUD_ACK_MAGIC: [u8; 4] = *b"RDEC";
const CLOUD_ACK_VERSION: u16 = 1;
const CLOUD_ACK_BYTES: usize = 4 + 2 + 8;
const AUTHORITY_MAGIC: [u8; 4] = *b"RDEA";
const AUTHORITY_VERSION_V1: u16 = 1;
const AUTHORITY_VERSION_V2: u16 = 2;
const AUTHORITY_TIER_CLOUD: u8 = 1;
const AUTHORITY_TIER_REDUNDANT_GATEWAY: u8 = 2;

const _: () = {
    assert!(STREAM_META_VERSION == 1);
    assert!(SAMPLE_RECORD_VERSION == 1);
    assert!(SAMPLE_TOMBSTONE_VERSION == 1);
    assert!(SAMPLE_TOMBSTONE_BYTES == 46);
    assert!(CLOUD_ACK_VERSION == 1);
    assert!(CLOUD_ACK_BYTES == 14);
    assert!(AUTHORITY_VERSION_V1 == 1);
    assert!(AUTHORITY_VERSION_V2 == 2);
    assert!(EDGE_OUT_OF_ORDER_WINDOW_MAX <= 4096);
};

/// Durable [`EdgeStreamStore`] implementation backed by a real
/// [`RedDBRuntime`].
#[derive(Clone)]
pub struct RedDbEdgeStore {
    runtime: Arc<RedDBRuntime>,
}

impl std::fmt::Debug for RedDbEdgeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedDbEdgeStore").finish_non_exhaustive()
    }
}

impl RedDbEdgeStore {
    /// Wrap a [`RedDBRuntime`] as a durable [`EdgeStreamStore`].
    pub fn new(runtime: Arc<RedDBRuntime>) -> Self {
        Self { runtime }
    }

    /// Borrow the backing [`RedDBRuntime`].
    pub fn runtime(&self) -> &Arc<RedDBRuntime> {
        &self.runtime
    }

    /// Load the server's durable cloud [`CustodyAuthority`] from
    /// [`EDGE_AUTHORITY_COLLECTION`], or generate and persist a fresh Ed25519
    /// keypair on first boot so restarts keep the exact same verifying key.
    pub fn load_or_init_cloud_authority(
        runtime: &RedDBRuntime,
    ) -> Result<CustodyAuthority, EdgeReceiverError> {
        load_or_init_authority(
            runtime,
            CustodyTier::Cloud,
            EDGE_AUTHORITY_KEY,
            CLOUD_KEY_ID_PREFIX,
            DEFAULT_CLOUD_AUTHORITY_ID,
        )
    }

    /// Load the server's durable redundant-gateway [`CustodyAuthority`] from
    /// [`EDGE_AUTHORITY_COLLECTION`] under `"gateway.v1"`, or generate and
    /// persist a fresh Ed25519 keypair with `key_id = "gw-k-<hex8>"`.
    pub fn load_or_init_gateway_authority(
        runtime: &RedDBRuntime,
        authority_id: &str,
    ) -> Result<CustodyAuthority, EdgeReceiverError> {
        load_or_init_authority(
            runtime,
            CustodyTier::RedundantGateway,
            EDGE_GATEWAY_AUTHORITY_KEY,
            GATEWAY_KEY_ID_PREFIX,
            authority_id,
        )
    }

    /// Return the highest cloud-verified `contiguous_seq` durably recorded for
    /// `stream` (`0` if no upstream cloud receipt has been recorded yet).
    pub fn cloud_acked_seq(&self, stream: &StreamIdentity) -> Result<u64, EdgeReceiverError> {
        stream.validate()?;
        let _scope = InternalEdgeScope::enter();
        load_cloud_acked_seq(&self.runtime, stream)
    }

    /// Read-only validation of `records` against persisted stream metadata and
    /// `RDES`/`RDED` sample digests without mutating storage.
    pub fn validate_batch_against_store(
        &self,
        stream: &StreamIdentity,
        records: &[SampleRecord],
        now_ms: u64,
    ) -> Result<(), EdgeReceiverError> {
        validate_commit_inputs(stream, records)?;
        let _scope = InternalEdgeScope::enter();
        let persisted_meta = load_stream_meta(&self.runtime, stream)?.unwrap_or_default();
        let _ = plan_durable_commit(&self.runtime, stream, &persisted_meta, records, now_ms)?;
        Ok(())
    }

    /// Atomically record an upstream cloud-verified `through_seq` watermark
    /// under `cloud_ack:<canonical_stream_key>` and rewrite covered `RDES`
    /// sample records in `(prev_acked + 1)..=through_seq.min(contiguous_seq)`
    /// into 46-byte `RDED` digest-only tombstones inside ONE
    /// [`BatchTransaction`].
    ///
    /// Returns the number of `RDES` sample payloads reclaimed to `RDED`.
    pub fn record_cloud_ack_and_reclaim(
        &self,
        stream: &StreamIdentity,
        through_seq: u64,
    ) -> Result<usize, EdgeReceiverError> {
        stream.validate()?;
        if through_seq == 0 {
            return Ok(0);
        }

        let meta_key = canonical_stream_key(stream);
        let _stream_guard = lock_stream_commit(&meta_key);
        let _scope = InternalEdgeScope::enter();

        let Some(meta) = load_stream_meta(&self.runtime, stream)? else {
            return Ok(0);
        };
        let prev_acked = load_cloud_acked_seq(&self.runtime, stream)?;
        let effective_through = through_seq.min(meta.contiguous_seq);
        if effective_through <= prev_acked {
            return Ok(0);
        }

        let start_seq = prev_acked
            .checked_add(1)
            .ok_or(EdgeReceiverError::SequenceOverflow)?;
        let mut tombstones = Vec::new();
        for seq in start_seq..=effective_through {
            let entry =
                load_persisted_sample_entry(&self.runtime, stream, seq)?.ok_or_else(|| {
                    EdgeReceiverError::StoreUnavailable {
                        reason: format!(
                            "missing persisted edge sample for sequence {seq} during cloud reclaim"
                        ),
                    }
                })?;
            assert_eq!(
                entry.sequence(),
                seq,
                "invariant: loaded edge sample entry sequence matches requested key"
            );
            if let PersistedSampleEntry::Sample(sample) = entry {
                tombstones.push((
                    canonical_sample_key(stream, seq),
                    encode_persisted_tombstone(sample.sequence, sample.payload_blake3)?,
                ));
            }
        }

        let encoded_ack = encode_cloud_ack(effective_through);
        let ack_key = canonical_cloud_ack_key(stream);
        let reclaimed_count = tombstones.len();

        let transaction = BatchTransaction::begin(&self.runtime).map_err(store_unavailable)?;
        let ops = KvAtomicOps::new(&self.runtime);
        for (sample_key, tombstone_bytes) in tombstones {
            ops.set(
                CollectionModel::KV,
                EDGE_SAMPLES_COLLECTION,
                &sample_key,
                Value::Blob(tombstone_bytes),
                None,
                false,
            )
            .map_err(store_unavailable)?;
        }
        ops.set(
            CollectionModel::KV,
            EDGE_STREAM_META_COLLECTION,
            &ack_key,
            Value::Blob(encoded_ack),
            None,
            false,
        )
        .map_err(store_unavailable)?;
        transaction.commit().map_err(store_unavailable)?;

        Ok(reclaimed_count)
    }

    /// Read up to `limit` un-reclaimed committed samples for `stream` strictly
    /// after `after_seq`, in ascending `sequence` order, skipping `RDED`
    /// digest-only tombstones and validating every retained record's BLAKE3
    /// digest on read.
    pub fn committed_samples_checked(
        &self,
        stream: &StreamIdentity,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<SampleRecord>, EdgeReceiverError> {
        stream.validate()?;
        if limit == 0 {
            return Ok(Vec::new());
        }

        let _scope = InternalEdgeScope::enter();
        let Some(meta) = load_stream_meta(&self.runtime, stream)? else {
            return Ok(Vec::new());
        };

        let mut samples = Vec::new();
        if after_seq < meta.contiguous_seq {
            let start = after_seq
                .checked_add(1)
                .ok_or(EdgeReceiverError::SequenceOverflow)?;
            for seq in start..=meta.contiguous_seq {
                if samples.len() >= limit {
                    break;
                }
                push_if_unreclaimed_sample(&self.runtime, stream, seq, &mut samples)?;
            }
        }
        if samples.len() < limit {
            for &seq in meta
                .out_of_order
                .range((Bound::Excluded(after_seq), Bound::Unbounded))
            {
                if samples.len() >= limit {
                    break;
                }
                push_if_unreclaimed_sample(&self.runtime, stream, seq, &mut samples)?;
            }
        }
        Ok(samples)
    }
}

impl EdgeStreamStore for RedDbEdgeStore {
    fn commit_batch(
        &self,
        stream: &StreamIdentity,
        records: &[SampleRecord],
        now_ms: u64,
    ) -> Result<CommitBatchOutcome, EdgeReceiverError> {
        validate_commit_inputs(stream, records)?;

        let meta_key = canonical_stream_key(stream);
        let _stream_guard = lock_stream_commit(&meta_key);
        let _scope = InternalEdgeScope::enter();

        ensure_edge_kv_collection(
            &self.runtime,
            EDGE_STREAM_META_COLLECTION,
            "Internal edge stream watermark metadata (ADR 0089)",
        )
        .map_err(store_unavailable)?;
        ensure_edge_kv_collection(
            &self.runtime,
            EDGE_SAMPLES_COLLECTION,
            "Internal immutable edge stream sample payloads (ADR 0089)",
        )
        .map_err(store_unavailable)?;

        let persisted_meta = load_stream_meta(&self.runtime, stream)?.unwrap_or_default();
        let (candidate, to_write, accepted_records, deduplicated_records, known_gaps) =
            plan_durable_commit(&self.runtime, stream, &persisted_meta, records, now_ms)?;

        let encoded_meta = encode_stream_meta(&candidate)?;
        let transaction = BatchTransaction::begin(&self.runtime).map_err(store_unavailable)?;
        let ops = KvAtomicOps::new(&self.runtime);
        for (sample_key, sample_bytes) in to_write {
            ops.set(
                CollectionModel::KV,
                EDGE_SAMPLES_COLLECTION,
                &sample_key,
                Value::Blob(sample_bytes),
                None,
                false,
            )
            .map_err(store_unavailable)?;
        }
        ops.set(
            CollectionModel::KV,
            EDGE_STREAM_META_COLLECTION,
            &meta_key,
            Value::Blob(encoded_meta),
            None,
            false,
        )
        .map_err(store_unavailable)?;
        transaction.commit().map_err(store_unavailable)?;

        Ok(CommitBatchOutcome {
            accepted_records,
            deduplicated_records,
            contiguous_seq: candidate.contiguous_seq,
            last_contact_ms: candidate.last_contact_ms,
            known_gaps,
        })
    }

    fn stream_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeReceiverError> {
        Ok(self.stream_snapshot(stream)?.into_stream_status())
    }

    fn stream_snapshot(
        &self,
        stream: &StreamIdentity,
    ) -> Result<StreamStoreSnapshot, EdgeReceiverError> {
        stream.validate()?;
        let _scope = InternalEdgeScope::enter();
        let Some(meta) = load_stream_meta(&self.runtime, stream)? else {
            return Ok(StreamStoreSnapshot {
                stream: stream.clone(),
                contiguous_seq: 0,
                last_contact_ms: 0,
                known_gaps: Vec::new(),
                committed_sample_count: 0,
            });
        };
        let known_gaps = compute_known_gaps(meta.contiguous_seq, &meta.out_of_order)?;
        let contiguous_count = usize::try_from(meta.contiguous_seq).unwrap_or(usize::MAX);
        Ok(StreamStoreSnapshot {
            stream: stream.clone(),
            contiguous_seq: meta.contiguous_seq,
            last_contact_ms: meta.last_contact_ms,
            known_gaps,
            committed_sample_count: contiguous_count.saturating_add(meta.out_of_order.len()),
        })
    }

    fn committed_samples(&self, stream: &StreamIdentity) -> Vec<SampleRecord> {
        self.committed_samples_checked(stream, 0, usize::MAX)
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct PersistedStreamMeta {
    contiguous_seq: u64,
    last_contact_ms: u64,
    out_of_order: BTreeSet<u64>,
}

impl PersistedStreamMeta {
    fn contains_sequence(&self, sequence: u64) -> bool {
        sequence <= self.contiguous_seq || self.out_of_order.contains(&sequence)
    }
}

type PlannedCommit = (
    PersistedStreamMeta,
    Vec<(String, Vec<u8>)>,
    usize,
    usize,
    Vec<GapRange>,
);

fn plan_durable_commit(
    runtime: &RedDBRuntime,
    stream: &StreamIdentity,
    persisted_meta: &PersistedStreamMeta,
    records: &[SampleRecord],
    now_ms: u64,
) -> Result<PlannedCommit, EdgeReceiverError> {
    let mut candidate = persisted_meta.clone();
    let mut to_write = Vec::new();
    let mut accepted_records = 0usize;
    let mut deduplicated_records = 0usize;

    for record in records {
        if persisted_meta.contains_sequence(record.sequence) {
            let existing = load_persisted_sample_entry(runtime, stream, record.sequence)?
                .ok_or_else(|| EdgeReceiverError::StoreUnavailable {
                    reason: format!(
                        "persisted edge stream metadata references missing sequence {}",
                        record.sequence
                    ),
                })?;
            assert_eq!(
                existing.sequence(),
                record.sequence,
                "invariant: persisted edge sample entry sequence matches requested key"
            );
            let expected_blake3 = existing.payload_blake3();
            if expected_blake3 == record.payload_blake3 {
                deduplicated_records += 1;
                continue;
            }
            return Err(EdgeReceiverError::ConflictingPayload {
                sequence: record.sequence,
                expected_blake3,
                received_blake3: record.payload_blake3,
            });
        }

        assert!(
            record.sequence > candidate.contiguous_seq,
            "invariant: uncommitted sequence strictly exceeds candidate contiguous_seq"
        );
        let next_contiguous = candidate
            .contiguous_seq
            .checked_add(1)
            .ok_or(EdgeReceiverError::SequenceOverflow)?;
        if record.sequence == next_contiguous {
            candidate.contiguous_seq = record.sequence;
            advance_contiguous_from_out_of_order(&mut candidate)?;
        } else {
            let distance = record.sequence - candidate.contiguous_seq;
            if distance > EDGE_OUT_OF_ORDER_WINDOW_MAX {
                return Err(EdgeReceiverError::OutOfOrderWindowExceeded {
                    sequence: record.sequence,
                    contiguous_seq: candidate.contiguous_seq,
                    max_window: EDGE_OUT_OF_ORDER_WINDOW_MAX,
                });
            }
            let inserted = candidate.out_of_order.insert(record.sequence);
            assert!(
                inserted,
                "invariant: uncommitted sequence cannot already exist in out_of_order"
            );
        }

        to_write.push((
            canonical_sample_key(stream, record.sequence),
            encode_persisted_sample(record)?,
        ));
        accepted_records += 1;
    }

    let known_gaps = compute_known_gaps(candidate.contiguous_seq, &candidate.out_of_order)?;
    candidate.last_contact_ms = now_ms;
    assert!(
        candidate
            .out_of_order
            .first()
            .is_none_or(|&seq| seq > candidate.contiguous_seq),
        "invariant: every out_of_order sequence strictly exceeds contiguous_seq"
    );

    Ok((
        candidate,
        to_write,
        accepted_records,
        deduplicated_records,
        known_gaps,
    ))
}

/// Panic-safe RAII guard that runs internal `red.edge.*` storage operations
/// with embedded privilege scope after the HTTP/receiver layer has already
/// enforced caller authentication and strict tenant isolation.
struct InternalEdgeScope {
    previous_identity: Option<(String, crate::auth::Role)>,
    previous_principal: Option<crate::auth::UserId>,
    previous_tenant: Option<String>,
    previous_anonymous: bool,
}

impl InternalEdgeScope {
    fn enter() -> Self {
        let previous_anonymous = set_anonymous_request(false);
        let previous_identity = current_auth_identity();
        let previous_principal = current_auth_principal();
        let previous_tenant = current_tenant();
        clear_current_auth_identity();
        clear_current_tenant();
        Self {
            previous_identity,
            previous_principal,
            previous_tenant,
            previous_anonymous,
        }
    }
}

impl Drop for InternalEdgeScope {
    fn drop(&mut self) {
        set_anonymous_request(self.previous_anonymous);
        match (
            self.previous_principal.take(),
            self.previous_identity.take(),
        ) {
            (Some(principal), Some((_, role))) => set_current_auth_principal(principal, role),
            _ => clear_current_auth_identity(),
        }
        match self.previous_tenant.take() {
            Some(tenant) => set_current_tenant(tenant),
            None => clear_current_tenant(),
        }
    }
}

fn lock_stream_commit(stream_key: &str) -> MutexGuard<'static, ()> {
    const STRIPES: usize = 64;
    static LOCKS: OnceLock<Vec<Mutex<()>>> = OnceLock::new();
    let locks = LOCKS.get_or_init(|| (0..STRIPES).map(|_| Mutex::new(())).collect());
    let digest = blake3::hash(stream_key.as_bytes());
    let stripe = usize::from(digest.as_bytes()[0]) % STRIPES;
    locks[stripe]
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn canonical_stream_key(stream: &StreamIdentity) -> String {
    format!(
        "v1:{}:{}:{}:{:016x}",
        hex::encode(stream.tenant.as_bytes()),
        hex::encode(stream.device.as_bytes()),
        hex::encode(stream.stream.as_bytes()),
        stream.generation
    )
}

fn canonical_sample_key(stream: &StreamIdentity, sequence: u64) -> String {
    format!("{}:{sequence:020}", canonical_stream_key(stream))
}

fn canonical_cloud_ack_key(stream: &StreamIdentity) -> String {
    format!("cloud_ack:{}", canonical_stream_key(stream))
}

fn load_or_init_authority(
    runtime: &RedDBRuntime,
    tier: CustodyTier,
    storage_key: &str,
    key_id_prefix: &str,
    authority_id: &str,
) -> Result<CustodyAuthority, EdgeReceiverError> {
    validate_edge_identifier("authority_id", authority_id)?;
    static AUTHORITY_INIT_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _lock = AUTHORITY_INIT_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _scope = InternalEdgeScope::enter();

    if let Some(authority) = load_persisted_authority(runtime, storage_key, tier)? {
        return Ok(authority);
    }

    ensure_edge_kv_collection(
        runtime,
        EDGE_AUTHORITY_COLLECTION,
        "Internal Ed25519 custody authority state (ADR 0089)",
    )
    .map_err(store_unavailable)?;

    if let Some(authority) = load_persisted_authority(runtime, storage_key, tier)? {
        return Ok(authority);
    }

    let mut seed = [0u8; 32];
    os_random::fill_bytes(&mut seed).map_err(|reason| EdgeReceiverError::StoreUnavailable {
        reason: format!("failed to generate Ed25519 custody seed: {reason}"),
    })?;
    let signing_key = SigningKey::from_bytes(&seed);
    let verifying_bytes = signing_key.verifying_key().to_bytes();
    let key_id = format!("{key_id_prefix}{}", hex::encode(&verifying_bytes[..8]));
    let encoded = encode_persisted_authority(tier, authority_id, &key_id, seed)?;
    let decoded_check = decode_persisted_authority(&encoded, storage_key)?;
    assert_eq!(
        decoded_check.verifying_key().to_bytes(),
        verifying_bytes,
        "invariant: encoded custody authority round-trips identically"
    );
    assert_eq!(
        decoded_check.custody_tier(),
        tier,
        "invariant: encoded custody authority tier round-trips identically"
    );

    let transaction = BatchTransaction::begin(runtime).map_err(store_unavailable)?;
    KvAtomicOps::new(runtime)
        .set(
            CollectionModel::KV,
            EDGE_AUTHORITY_COLLECTION,
            storage_key,
            Value::Blob(encoded),
            None,
            false,
        )
        .map_err(store_unavailable)?;
    transaction.commit().map_err(store_unavailable)?;

    Ok(decoded_check)
}

fn push_if_unreclaimed_sample(
    runtime: &RedDBRuntime,
    stream: &StreamIdentity,
    seq: u64,
    out: &mut Vec<SampleRecord>,
) -> Result<(), EdgeReceiverError> {
    let entry = load_persisted_sample_entry(runtime, stream, seq)?.ok_or_else(|| {
        EdgeReceiverError::StoreUnavailable {
            reason: format!("missing persisted edge sample for sequence {seq}"),
        }
    })?;
    assert_eq!(
        entry.sequence(),
        seq,
        "invariant: loaded edge sample entry sequence matches requested key"
    );
    if let PersistedSampleEntry::Sample(sample) = entry {
        out.push(sample);
    }
    Ok(())
}

fn store_unavailable(err: RedDBError) -> EdgeReceiverError {
    EdgeReceiverError::StoreUnavailable {
        reason: err.to_string(),
    }
}

fn ensure_edge_kv_collection(
    runtime: &RedDBRuntime,
    collection: &str,
    description: &str,
) -> RedDBResult<()> {
    let db = runtime.db();
    let store = db.store();
    if store.get_collection(collection).is_none() {
        polymorphic_resolver::create_if_missing(&db, collection, CollectionModel::KV)?;
    }
    if db.collection_contract(collection).is_none() {
        db.save_collection_contract(edge_kv_collection_contract(collection, description))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        db.persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
    }
    Ok(())
}

fn edge_kv_collection_contract(name: &str, description: &str) -> CollectionContract {
    let now = u128::from(crate::utils::now_unix_millis());
    CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description: Some(description.to_string()),
        description_generated: false,
        declared_model: CollectionModel::KV,
        schema_mode: SchemaMode::Dynamic,
        origin: ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,
        ai_policy: None,
        stream_config: None,
    }
}

fn load_kv_blob(
    runtime: &RedDBRuntime,
    collection: &str,
    key: &str,
) -> Result<Option<Vec<u8>>, EdgeReceiverError> {
    let value = KvAtomicOps::new(runtime)
        .get(CollectionModel::KV, collection, key)
        .map_err(store_unavailable)?;
    match value {
        None => Ok(None),
        Some(Value::Blob(bytes)) => Ok(Some(bytes)),
        Some(_) => Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("corrupt non-blob value in `{collection}` under key `{key}`"),
        }),
    }
}

fn load_stream_meta(
    runtime: &RedDBRuntime,
    stream: &StreamIdentity,
) -> Result<Option<PersistedStreamMeta>, EdgeReceiverError> {
    let key = canonical_stream_key(stream);
    let Some(bytes) = load_kv_blob(runtime, EDGE_STREAM_META_COLLECTION, &key)? else {
        return Ok(None);
    };
    decode_stream_meta(&bytes).map(Some)
}

enum PersistedSampleEntry {
    Sample(SampleRecord),
    Tombstone {
        sequence: u64,
        payload_blake3: [u8; 32],
    },
}

impl PersistedSampleEntry {
    const fn sequence(&self) -> u64 {
        match self {
            Self::Sample(record) => record.sequence,
            Self::Tombstone { sequence, .. } => *sequence,
        }
    }

    const fn payload_blake3(&self) -> [u8; 32] {
        match self {
            Self::Sample(record) => record.payload_blake3,
            Self::Tombstone { payload_blake3, .. } => *payload_blake3,
        }
    }
}

fn load_persisted_sample_entry(
    runtime: &RedDBRuntime,
    stream: &StreamIdentity,
    sequence: u64,
) -> Result<Option<PersistedSampleEntry>, EdgeReceiverError> {
    let key = canonical_sample_key(stream, sequence);
    let Some(bytes) = load_kv_blob(runtime, EDGE_SAMPLES_COLLECTION, &key)? else {
        return Ok(None);
    };
    decode_persisted_sample_entry(&bytes).map(Some)
}

fn load_cloud_acked_seq(
    runtime: &RedDBRuntime,
    stream: &StreamIdentity,
) -> Result<u64, EdgeReceiverError> {
    let key = canonical_cloud_ack_key(stream);
    let Some(bytes) = load_kv_blob(runtime, EDGE_STREAM_META_COLLECTION, &key)? else {
        return Ok(0);
    };
    decode_cloud_ack(&bytes)
}

fn load_persisted_authority(
    runtime: &RedDBRuntime,
    storage_key: &str,
    expected_tier: CustodyTier,
) -> Result<Option<CustodyAuthority>, EdgeReceiverError> {
    let Some(bytes) = load_kv_blob(runtime, EDGE_AUTHORITY_COLLECTION, storage_key)? else {
        return Ok(None);
    };
    let authority = decode_persisted_authority(&bytes, storage_key)?;
    if authority.custody_tier() != expected_tier {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!(
                "persisted edge authority `{storage_key}` has tier {:?}, expected \
                 {expected_tier:?}",
                authority.custody_tier()
            ),
        });
    }
    Ok(Some(authority))
}

fn validate_commit_inputs(
    stream: &StreamIdentity,
    records: &[SampleRecord],
) -> Result<(), EdgeReceiverError> {
    stream.validate()?;
    if records.is_empty() {
        return Err(EdgeReceiverError::Wire(EdgeSyncError::EmptyBatch));
    }
    if records.len() > EDGE_BATCH_RECORDS_MAX {
        return Err(EdgeReceiverError::Wire(EdgeSyncError::BatchTooLarge {
            count: records.len(),
            max_records: EDGE_BATCH_RECORDS_MAX,
        }));
    }
    let mut previous_seq = 0u64;
    for record in records {
        record.validate()?;
        if record.sequence <= previous_seq {
            return Err(EdgeReceiverError::Wire(
                EdgeSyncError::NonMonotonicSequence {
                    previous_seq,
                    current_seq: record.sequence,
                },
            ));
        }
        previous_seq = record.sequence;
    }
    Ok(())
}

fn advance_contiguous_from_out_of_order(
    meta: &mut PersistedStreamMeta,
) -> Result<(), EdgeReceiverError> {
    loop {
        let Some(next_seq) = meta.contiguous_seq.checked_add(1) else {
            return Err(EdgeReceiverError::SequenceOverflow);
        };
        if !meta.out_of_order.remove(&next_seq) {
            return Ok(());
        }
        meta.contiguous_seq = next_seq;
    }
}

fn compute_known_gaps(
    contiguous_seq: u64,
    out_of_order: &BTreeSet<u64>,
) -> Result<Vec<GapRange>, EdgeReceiverError> {
    if out_of_order.is_empty() {
        return Ok(Vec::new());
    }
    let mut gaps = Vec::new();
    let mut expected_seq = contiguous_seq
        .checked_add(1)
        .ok_or(EdgeReceiverError::SequenceOverflow)?;

    for &present_seq in out_of_order {
        assert!(
            present_seq >= expected_seq,
            "invariant: out_of_order set is strictly ordered above contiguous_seq"
        );
        if present_seq > expected_seq {
            let end_seq_inclusive = present_seq - 1;
            let gap = GapRange::new(expected_seq, end_seq_inclusive)?;
            gaps.push(gap);
            if gaps.len() > EDGE_PENDING_GAPS_MAX {
                return Err(EdgeReceiverError::TooManyPendingGaps {
                    count: gaps.len(),
                    max_gaps: EDGE_PENDING_GAPS_MAX,
                });
            }
        }
        expected_seq = present_seq
            .checked_add(1)
            .ok_or(EdgeReceiverError::SequenceOverflow)?;
    }

    Ok(gaps)
}

fn encode_stream_meta(meta: &PersistedStreamMeta) -> Result<Vec<u8>, EdgeReceiverError> {
    let count = u32::try_from(meta.out_of_order.len()).map_err(|_| {
        EdgeReceiverError::StoreUnavailable {
            reason: "out_of_order set length overflowed u32".to_string(),
        }
    })?;
    let mut out = Vec::with_capacity(4 + 2 + 8 + 8 + 4 + meta.out_of_order.len() * 8);
    out.extend_from_slice(&STREAM_META_MAGIC);
    out.extend_from_slice(&STREAM_META_VERSION.to_le_bytes());
    out.extend_from_slice(&meta.contiguous_seq.to_le_bytes());
    out.extend_from_slice(&meta.last_contact_ms.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    for &seq in &meta.out_of_order {
        assert!(
            seq > meta.contiguous_seq,
            "invariant: encoded out_of_order sequence exceeds contiguous_seq"
        );
        out.extend_from_slice(&seq.to_le_bytes());
    }
    Ok(out)
}

fn decode_stream_meta(bytes: &[u8]) -> Result<PersistedStreamMeta, EdgeReceiverError> {
    let mut cursor = BlobCursor::new(bytes);
    cursor.expect_magic(STREAM_META_MAGIC, "stream_meta")?;
    let version = cursor.read_u16("stream_meta.version")?;
    if version != STREAM_META_VERSION {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("unsupported stream_meta version {version}"),
        });
    }
    let contiguous_seq = cursor.read_u64("stream_meta.contiguous_seq")?;
    let last_contact_ms = cursor.read_u64("stream_meta.last_contact_ms")?;
    let ooo_count =
        usize::try_from(cursor.read_u32("stream_meta.out_of_order_count")?).map_err(|_| {
            EdgeReceiverError::StoreUnavailable {
                reason: "stream_meta out_of_order_count overflowed usize".to_string(),
            }
        })?;
    let max_ooo = usize::try_from(EDGE_OUT_OF_ORDER_WINDOW_MAX).unwrap_or(usize::MAX);
    if ooo_count > max_ooo {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("stream_meta out_of_order_count {ooo_count} exceeds window bound"),
        });
    }
    let mut out_of_order = BTreeSet::new();
    let mut prev = contiguous_seq;
    for _ in 0..ooo_count {
        let seq = cursor.read_u64("stream_meta.out_of_order")?;
        if seq <= prev {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: "corrupt non-monotonic out_of_order entry in stream_meta".to_string(),
            });
        }
        out_of_order.insert(seq);
        prev = seq;
    }
    cursor.expect_eof("stream_meta")?;
    Ok(PersistedStreamMeta {
        contiguous_seq,
        last_contact_ms,
        out_of_order,
    })
}

fn encode_persisted_sample(record: &SampleRecord) -> Result<Vec<u8>, EdgeReceiverError> {
    record.validate()?;
    let payload_len = u32::try_from(record.payload.len()).map_err(|_| {
        EdgeReceiverError::Wire(EdgeSyncError::PayloadTooLarge {
            size_bytes: record.payload.len(),
            max_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
        })
    })?;
    let mut out = Vec::with_capacity(4 + 2 + 8 + 8 + 32 + 4 + record.payload.len());
    out.extend_from_slice(&SAMPLE_RECORD_MAGIC);
    out.extend_from_slice(&SAMPLE_RECORD_VERSION.to_le_bytes());
    out.extend_from_slice(&record.sequence.to_le_bytes());
    out.extend_from_slice(&record.event_time_ns.to_le_bytes());
    out.extend_from_slice(&record.payload_blake3);
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&record.payload);
    Ok(out)
}

fn decode_persisted_sample(bytes: &[u8]) -> Result<SampleRecord, EdgeReceiverError> {
    let mut cursor = BlobCursor::new(bytes);
    cursor.expect_magic(SAMPLE_RECORD_MAGIC, "sample")?;
    let version = cursor.read_u16("sample.version")?;
    if version != SAMPLE_RECORD_VERSION {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("unsupported sample version {version}"),
        });
    }
    let sequence = cursor.read_u64("sample.sequence")?;
    let event_time_ns = cursor.read_i64("sample.event_time_ns")?;
    let payload_blake3 = cursor.read_exact::<32>("sample.payload_blake3")?;
    let payload_len = usize::try_from(cursor.read_u32("sample.payload_len")?).map_err(|_| {
        EdgeReceiverError::StoreUnavailable {
            reason: "sample payload_len overflowed usize".to_string(),
        }
    })?;
    if payload_len > EDGE_SAMPLE_PAYLOAD_BYTES_MAX {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("persisted sample payload length {payload_len} exceeds limit"),
        });
    }
    let payload = cursor.read_bytes(payload_len, "sample.payload")?;
    cursor.expect_eof("sample")?;

    let record = SampleRecord {
        sequence,
        event_time_ns,
        payload,
        payload_blake3,
    };
    record.validate()?;
    Ok(record)
}

fn decode_persisted_sample_entry(bytes: &[u8]) -> Result<PersistedSampleEntry, EdgeReceiverError> {
    if bytes.len() < 4 {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: "truncated persisted edge sample header".to_string(),
        });
    }
    let magic: [u8; 4] = bytes[..4]
        .try_into()
        .expect("invariant: checked bytes.len() >= 4 before slicing magic");
    if magic == SAMPLE_RECORD_MAGIC {
        decode_persisted_sample(bytes).map(PersistedSampleEntry::Sample)
    } else if magic == SAMPLE_TOMBSTONE_MAGIC {
        decode_persisted_tombstone(bytes)
    } else {
        Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("corrupt persisted edge sample magic {magic:?}"),
        })
    }
}

fn encode_persisted_tombstone(
    sequence: u64,
    payload_blake3: [u8; 32],
) -> Result<Vec<u8>, EdgeReceiverError> {
    if sequence == 0 {
        return Err(EdgeReceiverError::Wire(EdgeSyncError::InvalidSequence {
            sequence,
        }));
    }
    let mut out = Vec::with_capacity(SAMPLE_TOMBSTONE_BYTES);
    out.extend_from_slice(&SAMPLE_TOMBSTONE_MAGIC);
    out.extend_from_slice(&SAMPLE_TOMBSTONE_VERSION.to_le_bytes());
    out.extend_from_slice(&sequence.to_le_bytes());
    out.extend_from_slice(&payload_blake3);
    assert_eq!(
        out.len(),
        SAMPLE_TOMBSTONE_BYTES,
        "invariant: RDED digest-only tombstone is exactly 46 bytes"
    );
    Ok(out)
}

fn decode_persisted_tombstone(bytes: &[u8]) -> Result<PersistedSampleEntry, EdgeReceiverError> {
    let mut cursor = BlobCursor::new(bytes);
    cursor.expect_magic(SAMPLE_TOMBSTONE_MAGIC, "sample_tombstone")?;
    let version = cursor.read_u16("sample_tombstone.version")?;
    if version != SAMPLE_TOMBSTONE_VERSION {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("unsupported sample_tombstone version {version}"),
        });
    }
    let sequence = cursor.read_u64("sample_tombstone.sequence")?;
    if sequence == 0 {
        return Err(EdgeReceiverError::Wire(EdgeSyncError::InvalidSequence {
            sequence,
        }));
    }
    let payload_blake3 = cursor.read_exact::<32>("sample_tombstone.payload_blake3")?;
    cursor.expect_eof("sample_tombstone")?;
    Ok(PersistedSampleEntry::Tombstone {
        sequence,
        payload_blake3,
    })
}

fn encode_cloud_ack(acked_seq: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(CLOUD_ACK_BYTES);
    out.extend_from_slice(&CLOUD_ACK_MAGIC);
    out.extend_from_slice(&CLOUD_ACK_VERSION.to_le_bytes());
    out.extend_from_slice(&acked_seq.to_le_bytes());
    assert_eq!(
        out.len(),
        CLOUD_ACK_BYTES,
        "invariant: encoded cloud_ack watermark has fixed 14-byte layout"
    );
    out
}

fn decode_cloud_ack(bytes: &[u8]) -> Result<u64, EdgeReceiverError> {
    let mut cursor = BlobCursor::new(bytes);
    cursor.expect_magic(CLOUD_ACK_MAGIC, "cloud_ack")?;
    let version = cursor.read_u16("cloud_ack.version")?;
    if version != CLOUD_ACK_VERSION {
        return Err(EdgeReceiverError::StoreUnavailable {
            reason: format!("unsupported cloud_ack version {version}"),
        });
    }
    let acked_seq = cursor.read_u64("cloud_ack.acked_seq")?;
    cursor.expect_eof("cloud_ack")?;
    Ok(acked_seq)
}

fn encode_persisted_authority(
    tier: CustodyTier,
    authority_id: &str,
    key_id: &str,
    seed: [u8; 32],
) -> Result<Vec<u8>, EdgeReceiverError> {
    validate_edge_identifier("authority_id", authority_id)?;
    validate_edge_identifier("key_id", key_id)?;
    let tier_byte = match tier {
        CustodyTier::Cloud => AUTHORITY_TIER_CLOUD,
        CustodyTier::RedundantGateway => AUTHORITY_TIER_REDUNDANT_GATEWAY,
    };
    let auth_len =
        u32::try_from(authority_id.len()).map_err(|_| EdgeReceiverError::StoreUnavailable {
            reason: "authority_id length overflowed u32".to_string(),
        })?;
    let key_len = u32::try_from(key_id.len()).map_err(|_| EdgeReceiverError::StoreUnavailable {
        reason: "key_id length overflowed u32".to_string(),
    })?;
    let mut out = Vec::with_capacity(4 + 2 + 1 + 4 + authority_id.len() + 4 + key_id.len() + 32);
    out.extend_from_slice(&AUTHORITY_MAGIC);
    out.extend_from_slice(&AUTHORITY_VERSION_V2.to_le_bytes());
    out.push(tier_byte);
    out.extend_from_slice(&auth_len.to_le_bytes());
    out.extend_from_slice(authority_id.as_bytes());
    out.extend_from_slice(&key_len.to_le_bytes());
    out.extend_from_slice(key_id.as_bytes());
    out.extend_from_slice(&seed);
    Ok(out)
}

fn decode_persisted_authority(
    bytes: &[u8],
    storage_key: &str,
) -> Result<CustodyAuthority, EdgeReceiverError> {
    let mut cursor = BlobCursor::new(bytes);
    cursor.expect_magic(AUTHORITY_MAGIC, "authority")?;
    let version = cursor.read_u16("authority.version")?;
    let tier = match version {
        AUTHORITY_VERSION_V1 => {
            if storage_key != EDGE_AUTHORITY_KEY {
                return Err(EdgeReceiverError::StoreUnavailable {
                    reason: format!(
                        "legacy v1 authority format is only valid for `{EDGE_AUTHORITY_KEY}`, \
                         found under `{storage_key}`"
                    ),
                });
            }
            CustodyTier::Cloud
        }
        AUTHORITY_VERSION_V2 => match cursor.read_u8("authority.tier")? {
            AUTHORITY_TIER_CLOUD => CustodyTier::Cloud,
            AUTHORITY_TIER_REDUNDANT_GATEWAY => CustodyTier::RedundantGateway,
            other => {
                return Err(EdgeReceiverError::StoreUnavailable {
                    reason: format!("corrupt persisted authority tier byte 0x{other:02x}"),
                });
            }
        },
        other => {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: format!("unsupported authority version {other}"),
            });
        }
    };
    let authority_id = cursor.read_bounded_string("authority_id")?;
    let key_id = cursor.read_bounded_string("key_id")?;
    let seed = cursor.read_exact::<32>("authority.seed")?;
    cursor.expect_eof("authority")?;
    Ok(CustodyAuthority::from_seed(
        authority_id,
        key_id,
        tier,
        seed,
    )?)
}

struct BlobCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> BlobCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    fn expect_eof(&self, label: &'static str) -> Result<(), EdgeReceiverError> {
        if self.remaining() != 0 {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: format!(
                    "corrupt {label}: {} unexpected trailing bytes",
                    self.remaining()
                ),
            });
        }
        Ok(())
    }

    fn read_exact<const N: usize>(
        &mut self,
        label: &'static str,
    ) -> Result<[u8; N], EdgeReceiverError> {
        if self.remaining() < N {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: format!("truncated persisted edge blob while reading {label}"),
            });
        }
        let slice = &self.bytes[self.offset..self.offset + N];
        self.offset += N;
        Ok(slice
            .try_into()
            .expect("invariant: verified remaining >= N before slicing"))
    }

    fn expect_magic(
        &mut self,
        expected: [u8; 4],
        label: &'static str,
    ) -> Result<(), EdgeReceiverError> {
        let actual = self.read_exact::<4>(label)?;
        if actual != expected {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: format!("corrupt {label} magic {actual:?}"),
            });
        }
        Ok(())
    }

    fn read_u8(&mut self, label: &'static str) -> Result<u8, EdgeReceiverError> {
        Ok(self.read_exact::<1>(label)?[0])
    }

    fn read_u16(&mut self, label: &'static str) -> Result<u16, EdgeReceiverError> {
        Ok(u16::from_le_bytes(self.read_exact::<2>(label)?))
    }

    fn read_u32(&mut self, label: &'static str) -> Result<u32, EdgeReceiverError> {
        Ok(u32::from_le_bytes(self.read_exact::<4>(label)?))
    }

    fn read_u64(&mut self, label: &'static str) -> Result<u64, EdgeReceiverError> {
        Ok(u64::from_le_bytes(self.read_exact::<8>(label)?))
    }

    fn read_i64(&mut self, label: &'static str) -> Result<i64, EdgeReceiverError> {
        Ok(i64::from_le_bytes(self.read_exact::<8>(label)?))
    }

    fn read_bytes(
        &mut self,
        len: usize,
        label: &'static str,
    ) -> Result<Vec<u8>, EdgeReceiverError> {
        if len > self.remaining() {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: format!("truncated persisted edge blob while reading {label}"),
            });
        }
        let slice = &self.bytes[self.offset..self.offset + len];
        self.offset += len;
        Ok(slice.to_vec())
    }

    fn read_bounded_string(&mut self, field: &'static str) -> Result<String, EdgeReceiverError> {
        let len = usize::try_from(self.read_u32(field)?).map_err(|_| {
            EdgeReceiverError::StoreUnavailable {
                reason: format!("{field} length overflowed usize"),
            }
        })?;
        if len == 0 || len > EDGE_ID_LEN_MAX {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: format!("corrupt persisted {field} length {len}"),
            });
        }
        let raw = self.read_bytes(len, field)?;
        let text = String::from_utf8(raw).map_err(|_| EdgeReceiverError::StoreUnavailable {
            reason: format!("corrupt non-UTF-8 persisted {field}"),
        })?;
        validate_edge_identifier(field, &text)?;
        Ok(text)
    }
}
