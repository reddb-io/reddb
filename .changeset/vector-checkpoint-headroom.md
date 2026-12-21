---
"@reddb-io/cli": patch
---

Avoid premature checkpoint waits when an insert and its metadata change the same row. Keep the existing writer limits and fall back to conservative pacing when the mutation journal is incomplete.
