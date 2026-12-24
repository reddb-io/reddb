---
"@reddb-io/cli": patch
---

Replicas and cluster members now reuse the locations of current row versions when applying updates. Previously, each update could read the entire table. The first update after a restart can still read the table once. A missing or stale location can also require another scan.

If an older fault left a row visible twice on a replica, the first update of its table after startup now closes superseded versions and logs how many it found. Previously only an update to the affected row could repair it. Databases that use branches still scan the table for each update.
