---
"@reddb-io/cli": patch
---

**`QUEUE READ` returns its messages also while a primary cannot write its replication log.** `QUEUE ACK` then succeeds too, unless the commit policy asks for replicas that have not confirmed it. Before, both answered `queue '...' not found` although the server had stored the delivery or the acknowledgement. Such a read counted as a delivery, so a message could reach its last attempt without any consumer seeing it.

- Replicas now also get the removal of a message that is acknowledged at that moment, and every message of a `QUEUE PUSH ... BATCH`.
- When a message has used up its attempts and the dead-letter queue does not take it, `QUEUE READ` and `QUEUE CLAIM` now return the other messages that they have taken. Before, they returned only the error, and those messages stayed hidden until their lock ended.
- An acknowledgement over the binary RedWire frame now also waits for the replicas that the commit policy asks for. With `ack_n` or `quorum`, it therefore takes longer than before.
