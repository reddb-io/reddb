use super::{
    spool::Spool, stream_relay_path, CustodyReceipt, Destination, Settings, SyncBatch, Uploader,
};
use reddb_mcu::edge::{authentic_relay_watermark, verifies_relay_receipt};
use reddb_wire::edge_sync::{
    decode_custody_receipt_json, encode_relay_envelope_json, RelayEnvelope,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::time::Duration;

pub(super) struct Outbox {
    spool: Mutex<Spool>,
    gaps: Mutex<HashMap<blake3::Hash, (u64, CustodyReceipt)>>,
    wake: mpsc::SyncSender<()>,
    pin: [u8; 32],
    destination: Destination,
    device: String,
    link: Uploader,
}

impl Outbox {
    pub(super) fn open(
        path: &Path,
        settings: &Settings,
        link: &Uploader,
    ) -> Result<Option<Arc<Self>>, String> {
        let Some(bytes) = settings.spool_bytes else {
            return Ok(None);
        };
        let mut filename = path.as_os_str().to_owned();
        let mut scope = blake3::Hasher::new();
        scope.update(&settings.pin);
        scope.update(settings.stream.tenant.as_bytes());
        scope.update(&[0, settings.destination as u8]);
        filename.push(format!(".relay-{}.rdes", &scope.finalize().to_hex()[..32]));
        let spool = Spool::open(Path::new(&filename), bytes)?;
        if let Some(mesh) = &link.mesh {
            mesh.set_load(spool.load());
        }
        let (wake, rx) = mpsc::sync_channel(1);
        let queue = Arc::new(Self {
            spool: Mutex::new(spool),
            gaps: Mutex::new(HashMap::new()),
            wake,
            pin: settings.pin,
            destination: settings.destination,
            device: settings.stream.device.clone(),
            link: link.clone(),
        });
        let weak = Arc::downgrade(&queue);
        std::thread::Builder::new()
            .name("sensor-forward".into())
            .spawn(move || Self::run(weak, rx))
            .map_err(|e| e.to_string())?;
        Ok(Some(queue))
    }

    pub(super) fn pending(&self) -> Option<usize> {
        Some(self.spool.lock().ok()?.pending_count())
    }

    pub(super) fn enqueue(
        &self,
        batch: &SyncBatch,
        hops: u8,
        previous: &str,
    ) -> Result<Option<CustodyReceipt>, String> {
        let mut spool = self.spool.lock().map_err(|_| "relay spool unavailable")?;
        super::spool::check_limits(batch, hops, previous)?;
        let key = Self::key(batch).ok_or("invalid relay batch")?;
        let gaps = self
            .gaps
            .lock()
            .map_err(|_| "relay watermarks unavailable")?;
        if let Some((_, receipt)) = gaps.get(&key) {
            return Ok(Some(receipt.clone()));
        }
        let repair = gaps.values().any(|(end, receipt)| {
            receipt.payload.stream == batch.stream
                && batch.records.first().is_some_and(|r| r.sequence <= *end)
        });
        let has_gaps = !gaps.is_empty();
        drop(gaps);
        if repair {
            drop(spool);
            return Self::forward(&self.link, &self.device, batch, hops, previous)
                .filter(|r| authentic_relay_watermark(self.destination, self.pin, batch, r))
                .map(Some)
                .ok_or_else(|| "relay gap repair requires upstream contact".into());
        }
        if let Some(receipt) = spool.receipt(batch) {
            if !verifies_relay_receipt(self.destination, self.pin, batch, &receipt) {
                return Err("stored relay receipt is invalid".into());
            }
            return Ok(Some(receipt));
        }
        let pending = spool.pending_count();
        let result = spool.put(batch, hops, previous);
        self.update_load(&spool, has_gaps);
        result?;
        if spool.pending_count() > pending {
            let _ = self.wake.try_send(());
        }
        Ok(None)
    }

    fn update_load(&self, spool: &Spool, repair: bool) {
        if let Some(mesh) = &self.link.mesh {
            mesh.set_load(if repair && spool.available() {
                spool.load().min(99)
            } else {
                spool.load()
            });
        }
    }

    fn key(batch: &SyncBatch) -> Option<blake3::Hash> {
        Some(blake3::hash(
            &reddb_wire::edge_sync::encode_sync_batch(batch).ok()?,
        ))
    }

    fn run(weak: Weak<Self>, rx: mpsc::Receiver<()>) {
        while let Some(queue) = weak.upgrade() {
            let next = queue.spool.lock().ok().and_then(|mut spool| spool.next());
            let Some((batch, hops, previous)) = next else {
                drop(queue);
                if rx.recv().is_err() {
                    return;
                }
                continue;
            };
            let link = queue.link.clone();
            let device = queue.device.clone();
            drop(queue);
            let receipt = Self::forward(&link, &device, &batch, hops, &previous);
            let Some(queue) = weak.upgrade() else { return };
            if let Some(receipt) = receipt
                .filter(|r| authentic_relay_watermark(queue.destination, queue.pin, &batch, r))
            {
                let Some(key) = Self::key(&batch) else { return };
                let Some(last) = batch.records.last() else {
                    return;
                };
                let Ok(mut spool) = queue.spool.lock() else {
                    return;
                };
                let Ok(mut gaps) = queue.gaps.lock() else {
                    return;
                };
                if receipt.payload.contiguous_seq >= last.sequence {
                    if let Err(err) = spool.complete(&batch, &receipt) {
                        queue.update_load(&spool, false);
                        tracing::error!(error = %err, "relay spool completion failed");
                        return;
                    }
                    gaps.remove(&key);
                    queue.update_load(&spool, !gaps.is_empty());
                    continue;
                }
                gaps.insert(key, (last.sequence, receipt));
                queue.update_load(&spool, true);
            }
            let delay =
                Duration::from_millis(500 / queue.pending().unwrap_or(1).clamp(1, 25) as u64);
            drop(queue);
            if matches!(
                rx.recv_timeout(delay),
                Err(mpsc::RecvTimeoutError::Disconnected)
            ) {
                return;
            }
        }
    }

    fn forward(
        link: &Uploader,
        device: &str,
        batch: &SyncBatch,
        hops: u8,
        previous: &str,
    ) -> Option<CustodyReceipt> {
        let envelope = RelayEnvelope::new(device, hops.checked_add(1)?, batch.clone()).ok()?;
        let body = encode_relay_envelope_json(&envelope).ok()?;
        let path = format!(
            "{}?receipt=required&compact=1",
            stream_relay_path(&batch.stream)
        );
        let reply = link
            .send(
                &path,
                &body,
                &batch.stream.device,
                previous,
                envelope.hop_count,
            )
            .ok()?;
        if reply.status != 200 {
            return None;
        }
        decode_custody_receipt_json(&reply.body).ok()
    }
}
