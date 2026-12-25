---
"@reddb-io/cli": patch
---

`COMMIT` no longer gets slower with the number of tables. Each one copied the definition of every table to see whether a graph has rules; now that answer is kept until a definition changes (B-1111).
