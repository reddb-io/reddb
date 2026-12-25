---
"@reddb-io/cli": patch
---

`QUEUE ACK`, `NACK`, `POP` and `READ` inside a transaction stay fast when other queues are busy. They went through the state of every message changed since the last checkpoint.
