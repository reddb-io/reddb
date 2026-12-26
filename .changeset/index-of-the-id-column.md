---
"@reddb-io/cli": patch
---

`WHERE id = ...` finds every row again in a table whose index on `id` the server created after the first rows. An insert now creates this index only in an empty table. The next start completes an index that already misses rows.
