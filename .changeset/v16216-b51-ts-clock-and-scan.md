---
"@reddb-io/cli": patch
---

Enable sealed-prefix `SqlProjection` and constant-multiplicity multi-device `ClockScheduleProof` across checkpoint and cold reopen (`B-51`), eliminate per-row `UnifiedRecord` secret-scan materialization on untyped/hypertable `GROUP BY` queries, and add hypertable chunk-guided streaming Top-K for unfiltered single-column `ORDER BY ... LIMIT` queries.
