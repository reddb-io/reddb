---
"@reddb-io/cli": patch
---

An approximate vector search finds the vectors that are left after deletes. `VECTOR SEARCH ... MODE APPROXIMATE` could return too few results, or none, because deleted vectors took the places of others. A search with a condition was affected most. `MODE EXACT` was right.
