---
"@reddb-io/cli": patch
---

A checkpoint can now reuse prepared rows and index entries when unrelated transactions open or close. It still rechecks rows affected by those transactions before saving them.
