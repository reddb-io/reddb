---
"@reddb-io/cli": patch
---

Fix primary-replica replication of durable `red.queue.meta` consumer-group metadata (`QUEUE GROUP CREATE`, `QUEUE GROUP SEEK`, durable `QUEUE READ` leases, and `FANOUT` `QUEUE ACK` watermarks and out-of-order ACK holes), invalidate follower `queue_hot_index` state on `red.queue.meta` inserts and deletes, and fail closed when `FANOUT` `QUEUE ACK`, `QUEUE ACK BATCH`, or `QUEUE GROUP SEEK` is invoked inside an explicit `BEGIN` transaction.
