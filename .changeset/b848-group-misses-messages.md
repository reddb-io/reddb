---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

A consumer group of a `FANOUT` queue no longer misses new messages:

- after `QUEUE POP` or the `TTL` had removed the messages that the group had finished, also after a restart. This works for existing databases too;
- when a transaction, or an event of a table, pushed a message and the group acknowledged later messages before the `COMMIT`;
- when a transaction took a message with `QUEUE POP` and ended with `ROLLBACK`;
- after `QUEUE LPUSH`. If a group has already finished a message, the new message goes behind the others instead of in front of them.

A read at the moment of a `COMMIT` can no longer hide the committed messages from later reads, in every kind of queue.
