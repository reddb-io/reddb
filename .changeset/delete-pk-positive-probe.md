---
"@reddb-io/cli": patch
---

Avoid full table scans for concurrent deletes when a unique integer primary key identifies one live row visible to the statement. Keep the original scan whenever the lookup is uncertain.
