---
"@reddb-io/cli": patch
---

A `FANOUT` queue no longer keeps records of single confirmations that a consumer group doesn't need any more. Some of them stayed in the store after a restart, a `NACK`, a `POP` or a transaction with a push, until their message was removed (B-986).
