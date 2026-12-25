---
"@reddb-io/cli": patch
---

An `UPDATE` or `DELETE` that a primary was running when it crashed could stay on the primary and never reach its replicas. For tables with event subscriptions, and for documents, it could be the other way round: the replicas had a change that the primary had lost. A primary now saves a change and what it sends to its replicas in one step. The same holds for queues: `PUSH`, `POP`, `READ`, `ACK`, `NACK`, `MOVE` and changes of queue settings and groups. A crash during `QUEUE MOVE` no longer leaves a message in both queues.
