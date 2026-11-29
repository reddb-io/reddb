---
"@reddb-io/cli": patch
---

`SELECT c FROM t WHERE … GROUP BY c ORDER BY c LIMIT n` over a composite index whose columns are an equality prefix, `c` bounded by a comparison and then the column the rest of the filter bounds is answered by walking the index from group to group, reading a row or two of each, instead of walking the table. Each row is still checked against the complete filter; a group none of whose rows passes sends the statement back to the walk. `IS NOT NULL` now bounds a composite index after an equality prefix.
