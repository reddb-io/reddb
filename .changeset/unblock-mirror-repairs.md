---
"@reddb-io/cli": patch
---

Prioritize repairs needed by waiting writes after a cluster election. Independent mirror proposals can reach the leader concurrently. In a degraded cluster, background copies briefly yield while a blocked batch resumes. Quorum, WAL verification and ownership checks are unchanged.

Start a repair pass when the set of live data members changes. Wake blocked batches on catalog publication so they can recheck the routing plan and required mirrors promptly.
