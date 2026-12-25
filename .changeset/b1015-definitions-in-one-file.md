---
"@reddb-io/cli": patch
---

In a database that is a single file without pages, a transaction no longer takes back definitions of other sessions. If the program was killed soon after the `COMMIT` of a transaction that had written the first row of a new collection, a table or a column that another session had made in the meantime could be missing after the next start. (B-1015)
