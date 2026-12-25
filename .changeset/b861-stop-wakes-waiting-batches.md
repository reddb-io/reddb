---
"@reddb-io/cli": patch
---

Stopping a cluster node inside a running process now also ends the replication batches that wait for another batch or for a snapshot. They could keep its database file open for up to five more seconds, so opening the file again failed with "Database is locked".
