---
"@reddb-io/cli": patch
---

Add pre-serialization Top-K partial aggregate pruning for distributed `GROUP BY ... ORDER BY ... LIMIT/OFFSET` queries when the sharding key guarantees one-owner-per-group (`B-70`) or when `ORDER BY` forms a strict total order over the full `GROUP BY` key (`B-70b`), preserving exact split-group merge semantics and zero wire-format changes.
