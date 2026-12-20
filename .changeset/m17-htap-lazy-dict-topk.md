---
"@reddb-io/cli": patch
---

Implement M-17 Query/HTAP columnar batch optimizations: Polars-style lazy decoding / late materialization (`SelectionVector` + `column_batch_from_block_lazy`, wired into `morsel_scan_and_aggregate_blocks`), dense direct-address group accumulators (`Int64`, `Bool`, zero-clone `Text` dictionary, and `DictEncodedColumn` up to `65,536` slots with automatic hash-map fallback), exact Top-K block occlusion culling (`batch_top_k_with_zones` & `columnar_top_k_blocks` preserving SQL tie-breaking and `NULLS FIRST/LAST`), and clean up a `clippy::let-and-return` warning in `reddb-file/src/write_governor.rs`.
