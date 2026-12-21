---
"@reddb-io/cli": patch
---

Fix missing rows when queries combine `rid` with other filters after updates, checkpoints, or `VACUUM`. Searches without `FROM` now find dynamic fields in documents, graph nodes, flexible tables, and time series, including rows stored on disk.
