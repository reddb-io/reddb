---
"@reddb-io/cli": minor
---

Add distributed SQL join engine and pushdown builder (`cluster::distributed_join`) supporting co-located 1-round joins, outer-join-safe broadcast joins with automatic hash-shuffle degradation, deterministic `blake3` hash-shuffle joins, outer-join-safe single-side predicate pushdown, partial `GROUP BY`/`HAVING` aggregation, and bounded Top-N pushdown.
