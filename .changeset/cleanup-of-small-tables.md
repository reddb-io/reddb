---
"@reddb-io/cli": patch
---

A small table that is updated often stays fast. Its old row versions counted as rows, so the server took it for a large table, and their cleanup waited for the next checkpoint (B-1215).
