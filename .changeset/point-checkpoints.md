---
"@reddb-io/cli": patch
---

Reduce write stalls on large time series by checkpointing new points in bounded batches while preserving existing compressed blocks.
