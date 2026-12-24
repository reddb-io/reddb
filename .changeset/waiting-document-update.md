---
"@reddb-io/cli": patch
---

When another writer commits while a document `UPDATE` waits for its lock, an expression such as `SET n = n + 1` can now use the index to find matching documents. This avoids scanning the collection for each waiting update.
