---
"@reddb-io/cli": patch
---

Redistribute ranges after a displaced data member returns to a stable sharded cluster.
Avoid persisting large one-off SQL results in the cache WAL and batch new overflow
rows during protected incremental checkpoints.
Keep the original quorum acknowledgement open for large sharded inserts during
checkpoint stalls. Make vector content and dimension predicates match SELECT output.
