---
"@reddb-io/cli": patch
---

A vector search with a metadata filter reads the fields of each candidate in
place, with one look-up, instead of copying all of them for every candidate.
