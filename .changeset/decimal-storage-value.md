---
"@reddb-io/cli": patch
---

Fix writes from DECIMAL into columns of other types. For example, copying 1.5 into a FLOAT column could store 15000.0. Existing rows stay unchanged. Check affected rows against the original decimal values and rewrite them where needed.
