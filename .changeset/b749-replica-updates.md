---
"@reddb-io/cli": patch
---

A replica no longer falls behind when the primary updates rows. For every updated row it read the whole table, so it applied fewer changes per second the larger the table was. The servers of a cluster did the same for the rows they receive from each other.

If an older fault left a row visible twice on a replica, the first update of its table after the start now repairs all such rows. The log then says `closed older versions of rows that were visible more than once` and how many. Until now, only an update of the row itself did that. A database that uses branches does not gain from this: its replicas still read the table for every update.
