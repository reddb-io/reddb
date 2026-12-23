---
"@reddb-io/cli": patch
---

After `ALTER TABLE ... ADD COLUMN`, rows inserted with the new column show its value at once. Before, a `SELECT` that named its columns and had a `WHERE` showed `NULL` until the next restart, and `INSERT ... SELECT` stored that `NULL`.
