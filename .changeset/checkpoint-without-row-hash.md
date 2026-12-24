---
"@reddb-io/cli": patch
---

A checkpoint no longer writes out every row in memory as text to find out whether a collection changed. It did so while writes waited. Writes wait less, most of all for documents and for large tables in memory.
