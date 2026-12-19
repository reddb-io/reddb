---
"@reddb-io/cli": patch
---

Eliminate multi-fsync replica apply stalls and Primary outbox scan/double-JSON overhead in Primary+Replica replication: enable single-fsync combined row+cursor+coalesced-relay publication on paged replicas for all plain batches (`len >= 1`, including `INSERT`/`UPDATE`/`DELETE`), encode Primary outbox rows in compact binary `RBO1` framing (`Value::Blob`, with legacy JSON compatibility), and track unretired/ready outbox batches in memory for O(1) retirement and zero-scan/zero-redecode publication.
