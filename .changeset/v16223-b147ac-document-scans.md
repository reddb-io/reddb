---
"@reddb-io/cli": patch
---

Skip provably out-of-range integer scores in document bitmap scans and compare simple nested JSON strings without building a JSON tree. Ambiguous values retain the existing evaluation path.
