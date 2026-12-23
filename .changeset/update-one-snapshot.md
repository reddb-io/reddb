---
"@reddb-io/cli": patch
---

`UPDATE` of many rows is faster: 50,000 rows of a table with four columns take 1.5 s instead of 25 s. The time now grows in step with the number of rows.
