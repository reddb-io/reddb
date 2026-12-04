---
"@reddb-io/cli": patch
---

Keep cached SQL results for indexed integer ranges when an update affects only rows outside the queried range. Use `red vcs impact` to see which rows a query gains or loses between two committed database revisions.
