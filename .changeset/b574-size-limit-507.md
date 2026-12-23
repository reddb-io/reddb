---
"@reddb-io/cli": patch
---

An `INSERT` into a database above `RED_MAX_DB_SIZE_BYTES` now answers HTTP `507 Insufficient Storage`, as documented, and no longer `429 Too Many Requests`.
