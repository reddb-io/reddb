---
"@reddb-io/cli": patch
---

After replaying appends to a sealed hypertable, RedDB can rebuild time bounds for the rows on disk before accepting queries. This can add startup time and keeps the first filtered query from spending its deadline scanning the entire history. Queries still include the replayed rows.
