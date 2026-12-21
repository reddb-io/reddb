---
"@reddb-io/cli": patch
---

Accelerate ordered `GROUP BY ... ORDER BY group_key [ASC|DESC] [LIMIT/OFFSET]` numeric aggregations using existing covering paged BTREE indexes with consume-before-advance cursor merging, Pigeonhole completeness certification, MVCC/policy/SSI safety gates, and prefix-row + overlay cost gating.
