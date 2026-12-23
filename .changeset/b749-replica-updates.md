---
"@reddb-io/cli": patch
---

A replica no longer falls behind when the primary updates rows. For every updated row it read the whole table, so it applied fewer changes per second the larger the table was. The servers of a cluster did the same for the rows they receive from each other.
