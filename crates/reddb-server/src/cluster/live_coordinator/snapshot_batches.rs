//! The receiver resets the range on the first request. Validate the entire
//! snapshot before that reset, consuming the source rows as we encode them.
use prost::Message;

use super::{
    frame_change_record_fragments, ChangeRecord, ClusterRangeBatchRequest, RedDBError, RedDBResult,
    DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
};

// Amortize snapshot RPCs and WAL batches while bounding uncompressed
// apply work. A single larger record can still travel alone if it fits.
const TARGET_BYTES: usize = 4 * 1024 * 1024;
const MAX_RECORDS: usize = 512;

// A new capture stamps every envelope with the current time. Only this
// transport timestamp may differ on replay. Include the full entity (with
// its own timestamps), metadata, position and authority in every receipt.
pub(super) fn receipt(records: &mut [ChangeRecord]) -> blake3::Hash {
    let mut hash = blake3::Hasher::new();
    let mut bytes = Vec::new();
    for record in records {
        bytes.clear();
        let timestamp = std::mem::take(&mut record.timestamp);
        record.encode_binary_into(&mut bytes);
        record.timestamp = timestamp;
        hash.update(&(bytes.len() as u64).to_le_bytes());
        hash.update(&bytes);
    }
    hash.finalize()
}

pub(super) fn prepare(
    records: Vec<ChangeRecord>,
    mut header: ClusterRangeBatchRequest,
    message_limit: usize,
) -> RedDBResult<Vec<ClusterRangeBatchRequest>> {
    header.is_range_snapshot = true;
    // Reserve room for the RDCB header, bytes field tag/length and both flags.
    // The final check below uses the actual compressed or raw protobuf.
    let target = TARGET_BYTES.min(message_limit.saturating_sub(header.encoded_len() + 32));
    let mut records = records
        .into_iter()
        .map(|record| record.encode_binary())
        .peekable();
    let mut batches = Vec::new();
    loop {
        let mut fragments = Vec::new();
        let mut bytes = 0;
        while fragments.len() < MAX_RECORDS {
            let Some(next) =
                records.next_if(|row| fragments.is_empty() || bytes + row.len() <= target)
            else {
                break;
            };
            bytes += next.len();
            fragments.push(next);
        }
        let mut request = header.clone();
        request.reset_range_before_apply = batches.is_empty();
        request.snapshot_final = records.peek().is_none();
        if !fragments.is_empty() {
            let slices: Vec<_> = fragments.iter().map(Vec::as_slice).collect();
            request.change_records_binary = frame_change_record_fragments(
                u32::try_from(slices.len()).expect("at most 512 records per snapshot batch"),
                &slices,
                DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
            );
        }
        let size = request.encoded_len();
        if size > message_limit {
            return Err(RedDBError::InvalidOperation(format!(
                "snapshot {}/{} chunk {} ({} records) requires {size} bytes, gRPC limit is {message_limit} bytes",
                request.collection, request.range_id, batches.len(), fragments.len()
            )));
        }
        let done = request.snapshot_final;
        batches.push(request);
        if done {
            return Ok(batches);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_wire::replication::{
        decode_change_batch_binary, encode_change_batch_binary, ChangeOperation,
    };

    fn header() -> ClusterRangeBatchRequest {
        ClusterRangeBatchRequest {
            collection: "attachments".into(),
            range_id: 42,
            term: 3,
            ownership_epoch: 9,
            owner_id: "owner".repeat(40),
            snapshot_watermark_lsn: 10_000,
            ..Default::default()
        }
    }

    fn row(lsn: u64, bytes: usize) -> ChangeRecord {
        ChangeRecord {
            term: 3,
            lsn,
            timestamp: 1,
            operation: ChangeOperation::Insert,
            collection: "attachments".into(),
            entity_id: lsn,
            entity_kind: "row".into(),
            entity_bytes: Some(vec![17; bytes]),
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: Some(42),
            ownership_epoch: Some(9),
        }
    }

    #[test]
    fn empty_snapshot_still_sends_one_reset_and_final() {
        let batches = prepare(vec![], header(), 1024).expect("empty snapshot fits");
        assert_eq!(batches.len(), 1);
        let req = &batches[0];
        assert!(req.is_range_snapshot && req.reset_range_before_apply && req.snapshot_final);
        assert!(req.change_records_binary.is_empty());
        assert_eq!(req.snapshot_watermark_lsn, 10_000);
        assert!(prepare(vec![], header(), req.encoded_len() - 1).is_err());
    }

    #[test]
    fn limit_includes_protobuf_envelope_and_actual_compressed_payload() {
        for size in [512, TARGET_BYTES + 1] {
            let rows = vec![row(1, size)];
            let expected = ClusterRangeBatchRequest {
                is_range_snapshot: true,
                reset_range_before_apply: true,
                snapshot_final: true,
                change_records_binary: encode_change_batch_binary(&rows),
                ..header()
            };
            let limit = expected.encode_to_vec().len();
            let batches = prepare(rows.clone(), header(), limit).expect("exact fit");
            assert_eq!(batches, [expected]);
            let error = prepare(rows, header(), limit - 1).expect_err("one byte over");
            assert!(error.to_string().contains("attachments/42 chunk 0"));
        }
    }

    #[test]
    fn split_before_limit_preserves_order_and_flags_on_retry() {
        let rows: Vec<_> = (1..=5).map(|lsn| row(lsn, 256)).collect();
        let batches = prepare(rows.clone(), header(), 1024).expect("bounded messages");
        assert_eq!(batches.len(), 3);
        let mut received = Vec::new();
        for (index, request) in batches.iter().enumerate() {
            assert!(request.encoded_len() <= 1024);
            assert_eq!(request.reset_range_before_apply, index == 0);
            assert_eq!(request.snapshot_final, index + 1 == batches.len());
            assert!(request.is_range_snapshot);
            assert_eq!(request.snapshot_watermark_lsn, 10_000);
            let chunk = decode_change_batch_binary(&request.change_records_binary).expect("RDCB");
            received.extend(chunk.into_iter().map(|record| record.lsn));
        }
        assert_eq!(received, [1, 2, 3, 4, 5]);
        assert_eq!(prepare(rows, header(), 1024).expect("retry"), batches);
    }

    #[test]
    fn oversized_late_row_rejects_entire_snapshot_before_reset() {
        let error = prepare(vec![row(1, 20), row(2, 1024)], header(), 1024)
            .expect_err("last row does not fit");
        assert!(error.to_string().contains("attachments/42 chunk 1"));
    }

    #[test]
    fn large_rows_use_fewer_round_trips_only_when_the_envelope_allows() {
        let rows: Vec<_> = (1..=90).map(|lsn| row(lsn, 100_000)).collect();
        let wide = prepare(rows.clone(), header(), 8 * 1024 * 1024).unwrap();
        let narrow = prepare(rows, header(), 1024 * 1024).unwrap();
        assert_eq!(wide.len(), 3);
        assert_eq!(narrow.len(), 9);
        assert!(narrow.iter().all(|req| req.encoded_len() <= 1024 * 1024));
    }

    #[test]
    fn bound_both_row_count_and_uncompressed_apply_work() {
        let mut rows: Vec<_> = (1..=513).map(|lsn| row(lsn, 1)).collect();
        rows.push(row(514, TARGET_BYTES / 2));
        rows.push(row(515, TARGET_BYTES / 2));
        let batches = prepare(rows, header(), 32 * 1024 * 1024).expect("compressed snapshots");
        let sizes: Vec<_> = batches
            .iter()
            .map(|req| {
                decode_change_batch_binary(&req.change_records_binary)
                    .expect("RDCB")
                    .len()
            })
            .collect();
        assert_eq!(sizes, [512, 2, 1]);
    }
}
