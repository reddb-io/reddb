---
"@reddb-io/cli": patch
---

Replicas get the messages that `QUEUE MOVE` puts into another queue (B-567). Before, a replica only removed them from the first queue, so they were lost when that replica became the primary. If you used `QUEUE MOVE` on a primary with replicas, build the replicas again from an empty folder.
