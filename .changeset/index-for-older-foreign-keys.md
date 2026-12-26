---
"@reddb-io/cli": patch
---

A `UNIQUE` that a table of an older version refers to with a `FOREIGN KEY` gets an index too. The server builds it once, beside the other statements, after a check had to read all rows of the referenced table. Until then such a check reads the table, as before. In a cluster, create that index by hand.
