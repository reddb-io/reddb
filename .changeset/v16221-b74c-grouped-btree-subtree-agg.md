---
"@reddb-io/cli": patch
---

Extend opt-in (default-OFF) covering BTREE subtree range aggregation with grouped `GROUP BY k` (plus optional `WHERE v BETWEEN`, `ORDER BY k`, `LIMIT`/`OFFSET`), prefix-range `WHERE k = ? AND v BETWEEN` acceleration, and lock-free observability counters (`hits`, `grouped_hits`, `prefix_range_hits`, `interior_leaves_skipped`, and `fallbacks_by_reason`).
