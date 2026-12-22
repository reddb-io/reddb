---
"@reddb-io/cli": patch
---

Fix `INSERT ... ON CONFLICT` on documents failing with a serialization conflict when several clients insert the same unique key at the same time.
