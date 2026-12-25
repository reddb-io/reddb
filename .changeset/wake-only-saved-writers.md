---
"@reddb-io/cli": patch
---

Concurrent writers sleep until their own bytes are on disk. Before, every flush of the write log also woke the writers of the next one, only for them to wait again (B-891).
