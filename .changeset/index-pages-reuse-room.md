---
"@reddb-io/cli": patch
---

A page of a table or an index reuses the room of removed and replaced entries before it splits, so files grow less when rows change. Saving a changed row that became longer writes its page once instead of twice.
