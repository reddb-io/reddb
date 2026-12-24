---
"@reddb-io/cli": patch
---

Fix `FANOUT` queues with `LEASE_DURABILITY VOLATILE` that could skip messages for good. It happened when messages were pushed at the same moment as the first read after a start. `DURABLE` queues, the default, were not affected.
