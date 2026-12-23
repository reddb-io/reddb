---
"@reddb-io/cli": patch
---

Conditions on a range, and long `IN` lists, now use the index of the column before the first checkpoint too, and for up to a fifth of the rows. v1.62.24 read the whole table in these cases.
