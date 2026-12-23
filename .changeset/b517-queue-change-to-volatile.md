---
"@reddb-io/cli": patch
---

Fix `ALTER QUEUE … SET LEASE_DURABILITY VOLATILE` on a queue in use. In `WORK` queues, the messages that a worker had at that moment were never delivered again. They now come back after their deadline, and `QUEUE ACK … BATCH` accepts them until then.
