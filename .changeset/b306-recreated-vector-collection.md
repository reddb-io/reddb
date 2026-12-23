---
"@reddb-io/cli": patch
---

Fix vector searches that returned no results after a collection was dropped, created again with the same name and filled with the same number of rows. Exact search was affected in every vector collection, and approximate search in collections created by their first `INSERT`. The bug was in versions 1.62.13 to 1.62.23.
