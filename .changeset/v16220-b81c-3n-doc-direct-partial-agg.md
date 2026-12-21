---
"@reddb-io/cli": patch
---

Accelerate distributed `3N` Document `GROUP BY` and partial aggregations (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) on both resident and paged stores via a zero-copy borrowed `RDOC` direct scan (`B-81c`), resolving logical `"id"` hash-slot ownership and referenced fields in one stack pass with full MVCC, moderation, install-fence, and fail-closed fallback parity.
