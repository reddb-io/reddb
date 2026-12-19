---
"@reddb-io/cli": patch
---

Remove dev-only `futures_util` import from `supervisor_service.rs` (using zero-dep biased `tokio::select!` for non-blocking `ReplicateRangeStream` frame draining), unlock zero-parse cluster fast paths (`try_fast_param_insert`, `try_fast_literal_batch_insert`, and cached `FastParamInsertPlan`/`FastPointLookupPlan`/Express-KV shard-key classification) inside `LocalExecGuard` while preserving single-flight read coalescing, hedged read reassignment, and CDC mirror capture, and encode hot-mirror `RangeCursor` records as compact binary `Value::Blob` (27/59 bytes, backwards-compatible with legacy text) with an O(1) `EntityId` cache in `UnifiedStore` (M-08 Part 3B).
