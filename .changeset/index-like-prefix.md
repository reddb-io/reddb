---
"@reddb-io/cli": patch
---

A query such as `SELECT id, email FROM orders WHERE email LIKE 'user1038%'` can use an ordered index on a TEXT column to find matching rows. The full pattern is still checked before applying the row limit.
