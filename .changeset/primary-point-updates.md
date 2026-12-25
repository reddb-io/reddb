---
"@reddb-io/cli": patch
---

On a primary, an `UPDATE` of one row by its primary key now takes the same short way as on a single server. It no longer goes through the full planner. The row and the record for the replicas still reach the disk in one write. (B-942)
