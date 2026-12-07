---
"@reddb-io/cli": patch
---

Large GROUP BY queries merge spilled aggregate states one hash partition at a time, reducing peak memory during consolidation.
