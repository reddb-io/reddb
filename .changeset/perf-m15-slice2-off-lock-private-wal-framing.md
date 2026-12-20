---
"@reddb-io/cli": patch
---

Implement **M-15 Slice 2**: off-lock private WAL framing, single-allocation flat `BulkUpsertEntityRecords` action encoding, and zero-rescan precomputed checkpoint proofs:

- Add `encode_native_record_with_names_into`, `write_bulk_upsert_action_header`, `PreframedCommitAction`, and `encode_preframed_tx_commit_batch_into` in `reddb-io-file`, producing byte-for-byte identical `TxCommitBatch` WAL frames while precomputing the `[action_len || action_bytes]` `crc32fast::Hasher` off-lock and finalizing under the WAL staging mutex via O(1) `Hasher::combine`.
- Add `append_paged_entity_records_bulk_action` in `reddb-io-engine` to serialize an entire multi-row batch directly into one contiguous `BulkUpsertEntityRecords` buffer (eliminating `N` per-row `Vec<u8>` allocations) while returning relative row spans.
- Add `PreparedBulkWalAction` + `CheckpointWalBatch::from_precomputed` + `DurableRows::remember_preparsed` + `bulk_insert_preframed_enqueued` so multi-row parallel batch inserts move action encoding, per-row checkpoint proof CRC32 hashing, and outer WAL payload CRC32 hashing 100% outside `row_constraint_lock`, `vault_publication_lock`, and `WalLaneQueue::pending`.
- Eliminate intermediate frame allocation and in-lock proof scanning on ordinary `WalLaneQueue::enqueue_commit_actions` (`retain == true`) commits as well.
