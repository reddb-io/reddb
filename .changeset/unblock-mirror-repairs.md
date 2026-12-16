---
"@reddb-io/cli": patch
---

Prioritize repairs needed by waiting writes after a cluster election. Independent mirror proposals can reach the leader concurrently. In a degraded cluster, background copies briefly yield while a blocked batch resumes. Quorum, WAL verification and ownership checks are unchanged.

Start a repair pass when the set of live data members changes. Wake blocked batches on catalog publication so they can recheck the routing plan and required mirrors promptly.

Retain work from simultaneous range checks when the collection, backing store, schema, segment revisions and row slots still match. During an election, prepare hashes for a completed copy that still awaits admission. It remains ineligible to serve data or take ownership.
