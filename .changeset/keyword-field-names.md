---
"@reddb-io/cli": patch
---

Fix indexes on fields and columns with a keyword as their name, such as `key`. `CREATE UNIQUE INDEX i ON t (key)` was stored under the name `KEY` and accepted duplicates. It now works like the same name in quotes. If you created such an index without quotes, drop it and create it again. If the data already has duplicates, creating it fails and names them.

`RETURNING`, `MERGE`, `JOIN ... USING` and `SET RETENTION ... ON` accept such names too.

`KV LIST k` showed nothing, because `KV PUT k.a` stores its entry in a collection with the name `K`. Both now use the same collection. For a collection that you created as `"k"`, write the quotes in every `KV` command.
