---
"@reddb-io/cli": patch
---

Wave 6A Cold-Scan Prefetch: add PG 19-style split `readahead_distance` / `combine_distance` read-stream engine (`reddb_file::read_stream`) with exponential cold-miss ramp-up, buffer-pool hit / random-jump decay, 128 KiB contiguous run coalescing, and pure-Rust Linux `io_uring` batched `IORING_OP_READ` / `IORING_OP_FADVISE` with automatic `preadv` / `posix_fadvise` / macOS `F_RDADVISE` / portable fallback; auto-tune `readahead_distance` and `combine_distance` in `HardwareEnvelope` / `AutoTuningPlan` (with live `HardwarePosture::Yielding` throttling) and wire adaptive coalesced prefetch & batched cold-scan reads into `Pager`.
