---
"@reddb-io/cli": patch
---

Fix `SEARCH CONTEXT` leaving out connected graph nodes when nodes or edges were stored on disk. Graph expansion now finds the same nodes on disk as in memory (B-182).
