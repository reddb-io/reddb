---
"@reddb-io/cli": patch
---

A `TREE` command or `CREATE TREE` between `BEGIN` and `COMMIT` no longer takes back definitions of other sessions. If the server was killed soon after the `COMMIT`, a tree, a table or a column that another session had made while the transaction was open could be missing after the next start. The same is true for the first row of a new collection in a transaction. (B-1006)
