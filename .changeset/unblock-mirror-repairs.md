---
"@reddb-io/cli": patch
---

Prioritize repairs needed by waiting writes after a cluster election. Independent mirror proposals can reach the leader concurrently. In a degraded cluster, background copies briefly yield while a blocked batch resumes. Quorum, WAL verification and ownership checks are unchanged.
