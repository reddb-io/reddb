---
"@reddb-io/cli": patch
---

The commit of a transaction no longer looks through all rows in memory of the tables it wrote when nobody else changed the same rows.
