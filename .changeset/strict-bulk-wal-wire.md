---
"@reddb-io/cli": patch
---

Eliminate redundant entity serialization, WAL framing clones, double outbox compression, and replica insert re-serialization on strict synchronous replication bulk inserts.
