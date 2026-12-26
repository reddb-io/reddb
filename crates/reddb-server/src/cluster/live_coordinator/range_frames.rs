use super::ClusterRangeStreamFrame as Frame;
use prost::Message;
use tokio::sync::mpsc::Sender;

pub(crate) const ROWS_PER_PART: usize = 4096;
pub(super) const MESSAGE_LIMIT: usize = 4 * 1024 * 1024;
const MAGIC: &[u8; 4] = b"RDCF";
const HEADER: usize = 12;
const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;

pub(super) async fn send(
    out: &Sender<Frame>,
    mut frame: Frame,
    records: u32,
    limit: usize,
) -> Result<(), &'static str> {
    let limit = limit.min(MESSAGE_LIMIT);
    if records as usize <= ROWS_PER_PART && frame.encoded_len() <= limit {
        return out
            .send(frame)
            .await
            .map_err(|_| "mirror stream send closed");
    }
    let payload = std::mem::take(&mut frame.change_records_binary);
    if payload.is_empty() || payload.len() > MAX_BATCH_BYTES {
        return Err("mirror batch exceeds assembly limit");
    }
    let available = limit.saturating_sub(frame.encoded_len() + HEADER + 6);
    let parts = (records as usize).div_ceil(ROWS_PER_PART).max(1);
    let step = available.min(payload.len().div_ceil(parts));
    if step == 0 {
        return Err("mirror envelope exceeds message limit");
    }
    for (index, bytes) in payload.chunks(step).enumerate() {
        let mut part = frame.clone();
        let data = &mut part.change_records_binary;
        data.reserve(HEADER + bytes.len());
        data.extend_from_slice(MAGIC);
        data.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        data.extend_from_slice(&((index * step) as u32).to_le_bytes());
        data.extend_from_slice(bytes);
        debug_assert!(part.encoded_len() <= limit);
        out.send(part)
            .await
            .map_err(|_| "mirror stream send closed")?;
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Assembly {
    pending: Option<(Frame, usize, Vec<u8>)>,
}

impl Assembly {
    pub(crate) async fn next(
        &mut self,
        stream: &mut tonic::Streaming<Frame>,
    ) -> Result<Option<Frame>, tonic::Status> {
        while let Some(frame) = stream.message().await? {
            if let Some(ready) = self.push(frame).map_err(tonic::Status::invalid_argument)? {
                return Ok(Some(ready));
            }
        }
        if self.pending.is_some() {
            return Err(tonic::Status::aborted("incomplete range batch"));
        }
        Ok(None)
    }

    pub(crate) fn push(&mut self, mut frame: Frame) -> Result<Option<Frame>, &'static str> {
        if !frame.change_records_binary.starts_with(MAGIC) {
            if self.pending.is_some() {
                return Err("interrupted range batch");
            }
            return Ok(Some(frame));
        }
        if frame.encoded_len() > MESSAGE_LIMIT || frame.change_records_binary.len() <= HEADER {
            return Err("invalid range fragment size");
        }
        let data = std::mem::take(&mut frame.change_records_binary);
        let total = u32::from_le_bytes(data[4..8].try_into().unwrap()) as usize;
        let offset = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
        let bytes = &data[HEADER..];
        if total > MAX_BATCH_BYTES || bytes.len() > total.saturating_sub(offset) {
            return Err("invalid range fragment extent");
        }
        let (mut first, size, mut payload) = match self.pending.take() {
            Some((first, size, payload)) if first == frame => (first, size, payload),
            Some(_) => return Err("range fragment changed its identity"),
            None => (frame, total, Vec::new()),
        };
        if size != total || offset != payload.len() {
            return Err("range fragments are not contiguous");
        }
        payload.extend_from_slice(bytes);
        if payload.len() < total {
            self.pending = Some((first, size, payload));
            // A dedicated test process can observe receipt before it sends
            // another fragment or closes the stream. Never signal on enqueue.
            #[cfg(test)]
            if let Some((seq, received)) = tests::FRAGMENT_RECEIVED.get() {
                if self
                    .pending
                    .as_ref()
                    .is_some_and(|(frame, _, _)| frame.seq == *seq)
                {
                    received.notify_one();
                }
            }
            return Ok(None);
        }
        first.change_records_binary = payload;
        Ok(Some(first))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn split(frame: Frame, records: u32, limit: usize) -> Vec<Frame> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        send(&tx, frame, records, limit).await.unwrap();
        drop(tx);
        let mut parts = Vec::new();
        while let Some(part) = rx.recv().await {
            assert!(part.encoded_len() <= limit.min(MESSAGE_LIMIT));
            parts.push(part);
        }
        parts
    }

    mod interrupted_insert;

    pub(super) static FRAGMENT_RECEIVED: std::sync::OnceLock<(u64, tokio::sync::Notify)> =
        std::sync::OnceLock::new();

    fn frame(bytes: usize) -> Frame {
        Frame {
            seq: 1234,
            collection: "events".to_owned(),
            range_id: 2,
            term: 3,
            owner_id: "first".to_owned(),
            ownership_epoch: 4,
            change_records_binary: vec![3; bytes],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn large_statement_limits_include_the_protobuf_envelope() {
        for (input, records, limit, count) in [
            (frame(1024), 4095, 2048, 1),
            (frame(1024), 4096, 2048, 1),
            (frame(1024), 4097, 2048, 2),
            (frame(MESSAGE_LIMIT), 20, MESSAGE_LIMIT * 8, 2),
            (frame(8000), 5000, 2048, 4),
            (frame(8192), 5000, 2048, 5),
        ] {
            let parts = split(input.clone(), records, limit).await;
            assert_eq!(parts.len(), count);
            let mut assembly = Assembly::default();
            for (i, part) in parts.into_iter().enumerate() {
                let complete = assembly.push(part).unwrap();
                if i + 1 == count {
                    assert_eq!(complete.as_ref(), Some(&input));
                } else {
                    assert_eq!(complete, None);
                }
            }
        }
    }

    #[tokio::test]
    async fn large_statement_incomplete_or_mixed_parts_never_publish_a_batch() {
        let input = frame(1024);
        let parts = split(input.clone(), 5000, 8192).await;
        let first = &parts[0];
        let last = &parts[1];
        assert!(Assembly::default().push(last.clone()).is_err());
        let mut other = last.clone();
        other.ownership_epoch += 1;
        let mut wrong_seq = last.clone();
        wrong_seq.seq += 1;
        let mut too_large = last.clone();
        too_large.change_records_binary[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        for invalid in [first.clone(), other, wrong_seq, too_large, input] {
            let mut assembly = Assembly::default();
            assert_eq!(assembly.push(first.clone()).unwrap(), None);
            assert!(assembly.push(invalid).is_err());
        }
    }
}
