---
"@reddb-io/cli": patch
---

`QUEUE EXTEND` on a queue with durable leases no longer drops the leases of every `LEASE_DURABILITY VOLATILE` queue on the server. Before, their consumers could no longer acknowledge the messages they were working on, and other consumers got the same messages again.
