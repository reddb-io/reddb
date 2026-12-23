---
"@reddb-io/cli": patch
---

Loading more than a million rows into a table with a primary key no longer makes inserts and lookups by key very slow. This happened when the server had no time to save the table during the load, and it stayed until a normal stop and start. It also affected `UNIQUE` indexes created with `USING HASH`.
