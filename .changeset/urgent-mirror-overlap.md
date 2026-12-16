---
"@reddb-io/cli": patch
---

Begin restoring up to two independent mirrors while the cluster publishes a change of ownership. Only a live owner with a blocked batch and a single eligible replacement can use this path. Snapshot fencing, WAL verification, joint writes and quorum checks still apply.

Prioritize waiting batches when preparing range hashes. A bounded table can prepare a range at first contact when its WAL tip is still available. Reuse the validated suffix during recovery and verify the reissued WAL independently.
