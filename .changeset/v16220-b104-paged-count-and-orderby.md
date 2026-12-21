---
"@reddb-io/cli": patch
---

Fix paged-store cluster `SELECT COUNT(*)` skipping disk-backed pages after owner restart (`B-104`) by using backing-aware `try_scan_for_each` / `try_scan_for_each_with_metadata` without holding `catalog.read()` across disk I/O (preserving MVCC + per-row TTL/retention visibility) and gating `can_use_direct_storage_scan` on `has_backing()` and declared column masking; preserve hidden `ORDER BY` sort keys across distributed scatter-read legs and strip them after merge-sort (`B-104b`), and keep `NULLS FIRST`/`NULLS LAST` invariant under `DESC` in distributed aggregate sorting.
