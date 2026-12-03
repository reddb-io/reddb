---
"@reddb-io/cli": patch
---

The periodic checkpoint no longer copies a whole table, with every writer waiting, because a scan of that table is in progress. It leaves the table where the previous checkpoint published it, keeps the WAL holding its changes, and writes them as a delta at the next checkpoint. A table may be deferred three times in a row before checkpoints wait for its readers, and never once the WAL reaches 256 MiB. New metrics: `reddb_checkpoint_reader_deferrals_total`, `reddb_checkpoint_deferred_collections`, `reddb_checkpoint_deferred_wal_bytes`, `reddb_checkpoint_forced_publications_total`.
