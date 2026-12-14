---
"@reddb-io/cli": patch
"@reddb-io/browser": patch
---

Reuse the query norm during cosine searches and index construction.
Growing vector segments now copy only the vectors and metadata selected for the result.
