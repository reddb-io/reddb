---
"@reddb-io/cli": patch
---

An `UPDATE` or upsert whose subquery uses `AS OF` is now refused. Run that `SELECT` first and use its values.
