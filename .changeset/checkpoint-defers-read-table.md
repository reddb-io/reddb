---
"@reddb-io/cli": patch
---

A periodic checkpoint asked for with `POST /checkpoint` and `{"defer_read_collections": true}` no longer copies a whole table, with every writer waiting, because a scan of that table is in progress. It leaves the table where the previous checkpoint published it, keeps the WAL holding its changes, and the next checkpoint writes them as a delta. After three uncut checkpoints the next ones wait for the readers first, and nothing is deferred once the WAL reaches 256 MiB or a quarter of resident memory. Checkpoints without the flag (operator, backup, snapshot, fork, memory pressure) never defer; checkpoints by write volume defer only with `RED_CHECKPOINT_DEFER_BY_VOLUME=true`.

Changes that apply without the flag too:

- Paged stores without bounded residency whose file has tree proofs (every file created by recent versions) now keep the WAL image of each write, as bounded-residency stores already did, so their checkpoints write a delta instead of copying a collection after any insert. Each write reads the in-memory file header once more to know whether the file has tree proofs.
- Each checkpoint validates only the part of the WAL's page-ownership journal appended since the previous validation, instead of reading the whole WAL with the writers held.
- A copy of a large table staged ahead of a checkpoint that turns out stale lets go of the table's base at once, so the checkpoint no longer takes its own staged copy for a reader of the table.
- A delta given up because the table's reader left just then is tried once more instead of copying the table.
- `POST /checkpoint` reads its body: a `defer_read_collections` that is not a boolean is answered with 400. An empty body or one that is not JSON is ignored, as before.

New metrics: `reddb_checkpoint_reader_deferrals_total`, `reddb_checkpoint_deferred_collections`, `reddb_checkpoint_deferred_wal_bytes`, `reddb_checkpoint_forced_publications_total`.
