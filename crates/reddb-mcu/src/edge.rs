use ed25519_dalek::{Signature, VerifyingKey};
use reddb_file::edge_journal::{
    EdgeJournal, EdgeJournalConfig, EdgeJournalError, EdgeJournalStats, JournalSample,
    ReclaimOutcome,
};
use reddb_file::VfsFile;
use reddb_types::serde_json::{from_slice, Value};
use reddb_wire::edge_sync::{
    decode_custody_receipt_json, encode_sync_batch_json, CustodyReceipt, CustodyTier, SampleRecord,
    SyncBatch,
};
use std::sync::{Arc, Weak};

pub use reddb_wire::edge_sync::StreamIdentity;
pub mod relay;
pub mod routes;

pub(crate) fn valid_segment(s: &str) -> bool {
    !matches!(s, "" | "." | "..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
}
pub use Sensor as Leaf;

pub const MAX_BATCH_BYTES: usize = 1024;
pub const MAX_BATCH_RECORDS: usize = 4;
pub const MAX_REPLY_BYTES: usize = 2048;
const INITIAL_RETRY_MS: u64 = 500;
const MAX_RETRY_MS: u64 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Destination {
    Standalone,
    ReplicatedCloud,
    RedundantGateway,
}

impl Destination {
    fn verify_receipt(
        self,
        key: &VerifyingKey,
        stream: &StreamIdentity,
        receipt: &CustodyReceipt,
    ) -> Result<(), RetryReason> {
        let payload = &receipt.payload;
        if &payload.stream != stream {
            return Err(RetryReason::InvalidReceipt);
        }
        let signature = Signature::try_from(receipt.signature.as_slice())
            .map_err(|_| RetryReason::InvalidReceipt)?;
        let message = payload
            .canonical_signing_bytes()
            .map_err(|_| RetryReason::InvalidReceipt)?;
        key.verify_strict(&message, &signature)
            .map_err(|_| RetryReason::InvalidReceipt)?;
        if !self.accepts(payload.custody_tier, payload.durable_replica_count) {
            return Err(RetryReason::InsufficientCustody);
        }
        Ok(())
    }

    fn accepts(self, tier: CustodyTier, copies: u16) -> bool {
        match self {
            Self::Standalone => tier == CustodyTier::Cloud && copies >= 1,
            Self::ReplicatedCloud => tier == CustodyTier::Cloud && copies >= 2,
            Self::RedundantGateway => tier == CustodyTier::RedundantGateway && copies >= 2,
        }
    }
}

pub fn verifies_relay_receipt(
    destination: Destination,
    pin: [u8; 32],
    batch: &SyncBatch,
    receipt: &CustodyReceipt,
) -> bool {
    let Some(last) = batch.records.last() else {
        return false;
    };
    receipt.payload.contiguous_seq >= last.sequence
        && authentic_relay_watermark(destination, pin, batch, receipt)
}

pub fn authentic_relay_watermark(
    destination: Destination,
    pin: [u8; 32],
    batch: &SyncBatch,
    receipt: &CustodyReceipt,
) -> bool {
    if batch.validate().is_err() {
        return false;
    }
    VerifyingKey::from_bytes(&pin).is_ok_and(|key| {
        destination
            .verify_receipt(&key, &batch.stream, receipt)
            .is_ok()
    })
}

pub(crate) fn queued_ack(reply: &[u8]) -> bool {
    reply.len() <= MAX_REPLY_BYTES
        && from_slice::<Value>(reply).is_ok_and(|ack| {
            ack["status"].as_str() == Some("queued")
                && ack["authorizes_eviction"].as_bool() == Some(false)
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryReason {
    Transport,
    Http(u16),
    InvalidReceipt,
    InsufficientCustody,
    Gap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    Offline,
    Idle,
    Waiting,
    RepairRequired { missing_from: u64 },
    Rejected { status: u16 },
    Replaying { after_seq: u64 },
    Retry { reason: RetryReason, after_ms: u64 },
    Confirmed(ReclaimOutcome),
}

pub enum Preparation {
    Ready(Upload),
    Progress(Progress),
}

pub struct Upload {
    token: Arc<()>,
    path: Arc<str>,
    body: Vec<u8>,
    after: u64,
    last: u64,
}

impl Upload {
    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn body(&self) -> &[u8] {
        &self.body
    }
}

enum ForwardPass {
    Sending { after: u64, through: u64 },
    ProbeHead,
}

pub struct Sensor<F: VfsFile> {
    journal: EdgeJournal<F>,
    needs_reopen: bool,
    stream: StreamIdentity,
    destination: Destination,
    key: VerifyingKey,
    path: Arc<str>,
    in_flight: Weak<()>,
    next_attempt_ms: u64,
    replay_after: Option<u64>,
    forwarding: Option<ForwardPass>,
    retry_ms: u64,
}

impl<F: VfsFile> Sensor<F> {
    pub fn open(
        file: F,
        capacity_bytes: u64,
        stream: StreamIdentity,
        destination: Destination,
        pinned_key: [u8; 32],
    ) -> Result<Self, EdgeJournalError> {
        if stream.validate().is_err()
            || !valid_segment(&stream.device)
            || !valid_segment(&stream.stream)
        {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "invalid leaf stream or path segment",
            });
        }
        let key =
            VerifyingKey::from_bytes(&pinned_key).map_err(|_| EdgeJournalError::InvalidConfig {
                reason: "invalid custody key",
            })?;
        let config = EdgeJournalConfig {
            segment_size_bytes: 4096,
            ..EdgeJournalConfig::new(capacity_bytes)
        };
        if file.file_len()? > 0 {
            file.sync_all()?;
        }
        let mut journal = EdgeJournal::create_or_open_for_stream(
            file,
            config,
            stream.generation,
            &stream.tenant,
            &stream.device,
            &stream.stream,
        )?;
        let generation = journal.stats().generation;
        if generation != stream.generation {
            return Err(EdgeJournalError::StaleGeneration {
                expected: generation,
                received: stream.generation,
            });
        }
        let stats = journal.stats();
        if stats.durable_receipt_seq > 0 && stats.active_segments > 0 {
            journal.apply_custody_receipt_with_tier(
                stats.receipt_generation,
                stats.durable_receipt_seq,
                stats.receipt_custody_is_gateway,
                true,
            )?;
        }
        let path = format!(
            "/v1/edge/streams/{}/{}/batches?receipt=required",
            stream.device, stream.stream
        );
        Ok(Self {
            journal,
            needs_reopen: false,
            stream,
            destination,
            key,
            path: path.into(),
            in_flight: Weak::new(),
            next_attempt_ms: 0,
            replay_after: None,
            forwarding: None,
            retry_ms: INITIAL_RETRY_MS,
        })
    }

    fn check_journal(&self) -> Result<(), EdgeJournalError> {
        if self.needs_reopen {
            return Err(EdgeJournalError::Io(std::io::Error::other(
                "reopen the sensor journal after a persistence error",
            )));
        }
        Ok(())
    }

    fn record_persistence_error(&mut self, error: &EdgeJournalError) {
        if matches!(
            error,
            EdgeJournalError::Io(_) | EdgeJournalError::LockPoisoned
        ) {
            self.needs_reopen = true;
        }
    }

    pub fn append(&mut self, time_ns: i64, payload: &[u8]) -> Result<u64, EdgeJournalError> {
        self.check_journal()?;
        if payload.len() > MAX_BATCH_BYTES {
            return Err(EdgeJournalError::RecordTooLarge {
                payload_bytes: payload.len(),
                max_payload_bytes: MAX_BATCH_BYTES,
            });
        }
        self.journal
            .append_durable(time_ns, payload)
            .inspect_err(|error| self.record_persistence_error(error))
    }

    pub fn stats(&self) -> EdgeJournalStats {
        self.journal.stats()
    }

    pub fn read_pending(
        &self,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<JournalSample>, EdgeJournalError> {
        self.check_journal()?;
        self.journal.read_batch(
            after_seq.max(self.stats().durable_receipt_seq),
            limit.min(MAX_BATCH_RECORDS),
            MAX_BATCH_BYTES,
        )
    }

    fn retry(&mut self, now: u64, reason: RetryReason) -> Progress {
        let after_ms = self.retry_ms;
        self.retry_ms = (after_ms * 2).min(MAX_RETRY_MS);
        self.retry_after(now, reason, after_ms)
    }

    fn retry_after(&mut self, now: u64, reason: RetryReason, after_ms: u64) -> Progress {
        self.next_attempt_ms = now.saturating_add(after_ms);
        Progress::Retry { reason, after_ms }
    }

    pub fn tick(
        &mut self,
        now_ms: u64,
        connected: bool,
        reply: &mut [u8; MAX_REPLY_BYTES],
        post: impl FnOnce(&str, &[u8], &mut [u8]) -> std::io::Result<(u16, usize)>,
    ) -> Result<Progress, EdgeJournalError> {
        let upload = match self.prepare_upload(now_ms, connected)? {
            Preparation::Progress(progress) => return Ok(progress),
            Preparation::Ready(upload) => upload,
        };
        let response = post(upload.path(), upload.body(), reply)
            .map(|(status, size)| (status, reply.get(..size).unwrap_or_default()));
        self.finish_upload(now_ms, upload, response)
    }

    pub fn prepare_upload(
        &mut self,
        now_ms: u64,
        connected: bool,
    ) -> Result<Preparation, EdgeJournalError> {
        self.prepare_encoded(now_ms, connected, encode_sync_batch_json)
    }

    pub(crate) fn prepare_encoded(
        &mut self,
        now_ms: u64,
        connected: bool,
        encode: impl FnOnce(&SyncBatch) -> Result<Vec<u8>, reddb_wire::edge_sync::EdgeSyncError>,
    ) -> Result<Preparation, EdgeJournalError> {
        self.check_journal()?;
        if self.in_flight.upgrade().is_some() {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "sensor upload already in progress",
            });
        }
        if !connected {
            self.next_attempt_ms = 0;
            self.retry_ms = INITIAL_RETRY_MS;
            return Ok(Preparation::Progress(Progress::Offline));
        }
        if now_ms < self.next_attempt_ms {
            return Ok(Preparation::Progress(Progress::Waiting));
        }
        let stats = self.stats();
        if stats.unacked_sample_count == 0 {
            return Ok(Preparation::Progress(Progress::Idle));
        }
        let after = match self.forwarding {
            Some(ForwardPass::Sending { after, .. }) => after,
            _ => self.replay_after.unwrap_or(stats.durable_receipt_seq),
        };
        let records = self
            .journal
            .read_batch(after, MAX_BATCH_RECORDS, MAX_BATCH_BYTES)?;
        if records.first().is_some_and(|r| r.sequence > after + 1) {
            self.forwarding = None;
            self.replay_after = None;
            return Ok(Preparation::Progress(Progress::RepairRequired {
                missing_from: after + 1,
            }));
        }
        let last = records
            .last()
            .ok_or(EdgeJournalError::InvalidConfig {
                reason: "pending batch is missing",
            })?
            .sequence;
        let invalid = |_| EdgeJournalError::InvalidConfig {
            reason: "invalid leaf batch",
        };
        let rows = records
            .into_iter()
            .map(|r| SampleRecord::new(r.sequence, r.event_time_ns, r.payload))
            .collect::<Result<Vec<_>, _>>()
            .map_err(invalid)?;
        let batch = SyncBatch::new(self.stream.clone(), rows).map_err(invalid)?;
        let body = encode(&batch).map_err(invalid)?;
        let token = Arc::new(());
        self.in_flight = Arc::downgrade(&token);
        Ok(Preparation::Ready(Upload {
            token,
            path: Arc::clone(&self.path),
            body,
            after,
            last,
        }))
    }

    pub fn finish_upload(
        &mut self,
        now_ms: u64,
        upload: Upload,
        response: std::io::Result<(u16, &[u8])>,
    ) -> Result<Progress, EdgeJournalError> {
        self.check_journal()?;
        if !Weak::ptr_eq(&self.in_flight, &Arc::downgrade(&upload.token)) {
            return Err(EdgeJournalError::InvalidConfig {
                reason: "upload does not match the active sensor request",
            });
        }
        let after = upload.after;
        let last = upload.last;
        drop(upload);
        let forwarding = self.forwarding.take();
        let Ok((status, reply)) = response else {
            return Ok(self.retry(now_ms, RetryReason::Transport));
        };
        if matches!(status, 400 | 403 | 409 | 413 | 422) {
            return Ok(Progress::Rejected { status });
        }
        if status == 202 && queued_ack(reply) {
            let reason = RetryReason::Http(status);
            let through = match forwarding {
                Some(ForwardPass::ProbeHead) => {
                    return Ok(self.retry_after(now_ms, reason, INITIAL_RETRY_MS));
                }
                Some(ForwardPass::Sending { through, .. }) => through,
                None => self.stats().next_seq - 1,
            };
            if last < through {
                self.forwarding = Some(ForwardPass::Sending {
                    after: last,
                    through,
                });
                return Ok(self.retry_after(now_ms, reason, 0));
            }
            if forwarding.is_some() {
                self.forwarding = Some(ForwardPass::ProbeHead);
            }
        }
        if status != 200 {
            return Ok(self.retry(now_ms, RetryReason::Http(status)));
        }
        if reply.len() > MAX_REPLY_BYTES {
            return Ok(self.retry(now_ms, RetryReason::InvalidReceipt));
        }
        let Ok(receipt) = decode_custody_receipt_json(reply) else {
            return Ok(self.retry(now_ms, RetryReason::InvalidReceipt));
        };
        if let Err(reason) = self
            .destination
            .verify_receipt(&self.key, &self.stream, &receipt)
        {
            return Ok(self.retry(now_ms, reason));
        }
        let payload = &receipt.payload;
        let confirmed = payload.contiguous_seq.min(last);
        let durable = self.stats().durable_receipt_seq;
        if confirmed == after.min(durable) {
            return Ok(self.retry(now_ms, RetryReason::Gap));
        }
        self.replay_after = None;
        if confirmed <= durable {
            self.replay_after = Some(confirmed);
            return Ok(Progress::Replaying {
                after_seq: confirmed,
            });
        }
        let reclaimed = self
            .journal
            .apply_custody_receipt_with_tier(
                self.stream.generation,
                confirmed,
                payload.custody_tier == CustodyTier::RedundantGateway,
                true,
            )
            .inspect_err(|error| self.record_persistence_error(error))?;
        self.retry_ms = INITIAL_RETRY_MS;
        self.next_attempt_ms = 0;
        Ok(Progress::Confirmed(reclaimed))
    }
}
