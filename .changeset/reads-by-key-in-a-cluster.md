---
"@reddb-io/cli": patch
---

In a cluster, a prepared read by key over the PostgreSQL port finds rows that only other servers have. It used to answer with no row.
