---
"@reddb-io/cli": patch
---

`CREATE INDEX` is refused when the table already has an index with that name. Before, the new index replaced the old one without an error: a `UNIQUE` index could disappear, and the table took duplicates from then on. To change an index, drop it first. `IF NOT EXISTS` still keeps the old index (B-883).
