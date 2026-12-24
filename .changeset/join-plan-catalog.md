---
"@reddb-io/cli": patch
---

A `JOIN` no longer takes two snapshots of the whole catalog to plan its reads. Joins that return a few rows through an index spend less time before the first row.
