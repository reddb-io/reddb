---
"@reddb-io/cli": patch
---

`VACUUM` could stop the server while the background cleanup read the same table. A vector search or a graph query at the same time could miss rows or read some twice. When a running query keeps `VACUUM` from giving memory back, its answer now says so.
