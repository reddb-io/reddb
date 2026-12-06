---
"@reddb-io/cli": patch
---

Replicate `CREATE TABLE ... TENANT BY` through the logical WAL so running replicas install tenant isolation before applying the table's rows.
