---
"@reddb-io/cli": patch
---

Writes no longer fail with `Collection already exists` when several clients are the first to use something that RedDB creates by itself: the error queue of a full event queue (`MAX_SIZE`), a new KV or CONFIG collection, or the first `HLL`, `SKETCH` or `FILTER`. With an event queue, the row of such a failed `INSERT` was stored, but its event was missing. If your application then repeated the `INSERT`, the row can be there twice. Keys no longer fail with `expected kv, got table` in the same situation.
