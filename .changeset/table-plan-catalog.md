---
"@reddb-io/cli": patch
---

Queries on one table, and the table part of a hybrid search, no longer take snapshots of the whole catalog to plan their reads. The time to plan a query does not grow with the number of rows in the database.
