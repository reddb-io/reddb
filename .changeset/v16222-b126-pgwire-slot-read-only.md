---
"@reddb-io/cli": patch
---

Reject PostgreSQL logical replication slot drops in read-only sessions and transactions before persistent slot metadata can change (B-126).
