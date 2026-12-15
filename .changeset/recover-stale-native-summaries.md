---
"@reddb-io/cli": patch
---

Keep unfinished checkpoint metadata out of allocator updates. On reopen, recover stale native summaries only when the internal metadata reproduces the published checksums. Read-only opens leave the file unchanged.
