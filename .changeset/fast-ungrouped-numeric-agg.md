---
"@reddb-io/cli": patch
---

Add a fast ungrouped scalar numeric aggregate path (`COUNT(*)`, `SUM`, `AVG`) over resident and backed table segments, optimize `try_scan_projected_for_group_agg` to scan resident overlay segments in a single linear pass, and add fast MVCC/moderation visibility and single-flat-segment parallelism in `scan_fold_with_workers`.
