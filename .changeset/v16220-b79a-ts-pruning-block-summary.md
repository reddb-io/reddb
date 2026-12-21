---
"@reddb-io/cli": patch
---

Add a pruning-only temporal bounds split (`necessary_time_bounds` / `pruning_time_filter` with explicit `residual_required` tracking) alongside unchanged strict `sealed_time_filter` proofs in `hypertable_pruning.rs`, and add the lazy 256-row closed-block `(min_ts, max_ts, prefix_max_ts)` Top-K primitive (`ts_block_summary.rs`) with strict `<` tie safety, overlay/tail handling, and automatic shuffle bypass (`B-79a`).
