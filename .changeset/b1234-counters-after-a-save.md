---
"@reddb-io/cli": patch
---

RedDB reloads saved counter fields, modes, aggregation rules and worker intervals on restart and database replacement. Replicas keep pending amounts until the primary consolidates them or the replica is promoted. The primary commits each counter value with its applied markers and refuses a new amount before saving if the group would exceed the replication limit.

Upgrade all nodes and verify counter state against the primary before failover. Older primaries did not replicate counter writes, and older replicas could consolidate amounts independently.
