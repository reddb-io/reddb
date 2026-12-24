---
"@reddb-io/cli": patch
---

Replicas follow `QUEUE ACK`, `POP`, `PURGE`, `TRUNCATE QUEUE` and the last `NACK` on a `VERSIONED` queue (B-561). Before, the messages stayed on the replica and were delivered again after it became the primary. Build replicas with `VERSIONED` queues again from an empty folder.
