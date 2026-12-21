---
"@reddb-io/cli": patch
---

Fail closed `QUEUE GROUP CREATE` and all `FANOUT` `QUEUE READ` operations (both `DURABLE` and `VOLATILE`, existing and implicit `_fanout_*` consumer groups) inside explicit `BEGIN`/`COMMIT`/`ROLLBACK` transactions (`B-86d`) before resolving/creating consumer groups or delivering leases, while leaving `PEEK`/`LEN`/`PENDING`, `WORK` queues, and all autocommit paths unchanged.
