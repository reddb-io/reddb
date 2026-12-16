---
"@reddb-io/cli": patch
---

Begin restoring up to two independent mirrors while the cluster publishes a change of ownership. Only a live owner with a blocked batch and a single eligible replacement can use this path. Snapshot fencing, WAL verification, joint writes and quorum checks still apply.
