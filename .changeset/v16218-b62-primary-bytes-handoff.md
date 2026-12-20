---
"@reddb-io/cli": patch
---

Eliminate per-recipient `Bytes::from_owner` allocations on active primary-to-replica WAL streams (`B-62`):

- On the active-stream publish path (`active_wal_streams > 0`), transfer each owned encoded `Vec<u8>` into `bytes::Bytes` once with bounded retained capacity (`owned_vec_to_bounded_bytes`), sharing cheap `Bytes` handles across `WalBuffer`, `ProjectionMsg::Append`, and every streaming `GrpcWalStreamRecord` while keeping the 0-stream `Arc<[u8]>` path unchanged.
- Add verified O(1) tail-position lookup on monotone `WalBuffer` rings with `partition_point` fallback, cap `PrimaryProjectionWorker::coalesced` retained capacity, pre-reserve `take_wal_stream_chunk` record vectors, and compute exact `GrpcWalStreamRecord` wire lengths before popping records so oversize chunks fail closed without extra clones.
