---
"@reddb-io/cli": patch
---

`UPDATE` of many rows no longer gets slower with every row it changes: the time now grows in step with the number of rows.
