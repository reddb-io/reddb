use std::io;

use reddb_wire::edge_sync::{encode_relay_envelope_json, RelayEnvelope, SyncBatch};

use super::{
    valid_segment, Sensor, StreamIdentity, MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_REPLY_BYTES,
};
use crate::VfsFile;

pub const MAX_RELAY_HOPS: u8 = 8;

pub struct Relay {
    stream: StreamIdentity,
}

impl<F: VfsFile> Sensor<F> {
    pub fn relay(&self) -> Relay {
        Relay {
            stream: self.stream.clone(),
        }
    }
}

impl Relay {
    pub fn forward(
        &self,
        batch: SyncBatch,
        prior_hops: u8,
        reply: &mut [u8],
        post: impl FnOnce(&str, &[u8], &mut [u8]) -> io::Result<(u16, usize)>,
    ) -> io::Result<(u16, usize)> {
        if prior_hops >= MAX_RELAY_HOPS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "relay hop limit reached",
            ));
        }
        if batch.stream.tenant != self.stream.tenant || batch.stream.device == self.stream.device {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected another device in the same tenant",
            ));
        }
        if batch.records.len() > MAX_BATCH_RECORDS
            || batch
                .records
                .iter()
                .try_fold(MAX_BATCH_BYTES, |left, r| left.checked_sub(r.payload.len()))
                .is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "relay batch exceeds sensor limits",
            ));
        }
        let invalid = |err| io::Error::new(io::ErrorKind::InvalidInput, err);
        let envelope =
            RelayEnvelope::new(&self.stream.device, prior_hops + 1, batch).map_err(invalid)?;
        let origin = &envelope.batch.stream;
        if !valid_segment(&origin.device) || !valid_segment(&origin.stream) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid relay path segment",
            ));
        }
        let path = format!(
            "/v1/edge/streams/{}/{}/relay?receipt=required&compact=1",
            origin.device, origin.stream
        );
        let body = encode_relay_envelope_json(&envelope).map_err(invalid)?;
        drop(envelope);
        let capacity = reply.len().min(MAX_REPLY_BYTES);
        let (status, size) = post(&path, &body, &mut reply[..capacity])?;
        if size > capacity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "relay reply exceeds buffer",
            ));
        }
        Ok((status, size))
    }
}
