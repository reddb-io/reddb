---
"@reddb-io/cli": patch
---

Loading more than a million rows into a table with a primary key no longer makes inserts and lookups by key very slow, neither during the load nor after a server that was killed during it starts again. This also affected `UNIQUE` indexes created with `USING HASH`. While the server saves a large table, an insert can still wait for that save: about 25 seconds with 3 million rows and a memory limit of 512 MiB.
