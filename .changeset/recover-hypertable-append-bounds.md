---
"@reddb-io/cli": patch
---

When reopening a hypertable with historical chunks, RedDB can rebuild time bounds for the rows on disk before accepting queries, even if the chunks are still in row storage. This can add startup time and keeps the first filtered query from spending its deadline scanning the entire history. Queries still include any replayed appends.
