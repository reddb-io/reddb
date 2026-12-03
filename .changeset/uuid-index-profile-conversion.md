---
"@reddb-io/cli": patch
---

Use the same 16-byte UUID key for indexed writes and lookups. Preserve declared UUID columns when converting an embedded database to paged storage so indexed AND queries continue to find legacy rows after reopening.
