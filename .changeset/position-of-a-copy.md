---
"@reddb-io/cli": patch
---

The first copy for a new replica and a backup name the position of the rows that are in them (B-1124). Since 1.62.29 that position could be a moment behind, so the replica or the restore got a few changes a second time. The rows were right at the end. The replication status shows the current position too.
