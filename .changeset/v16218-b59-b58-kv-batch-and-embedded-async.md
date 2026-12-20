---
"@reddb-io/cli": patch
---

Batch multi-row `INSERT INTO ... KV VALUES` commits and enable live `async_window` durability on embedded single-file stores (`B-59` + `B-58`):

- Batch multi-row `InsertEntityType::Kv` statements in `impl_dml.rs` through a new `kv_write::create_batch` helper that writes all rows via one `MutationEngine::apply` / `bulk_insert` WAL commit, and capture `bulk_insert` + per-row `set_metadata` writes in a single WAL commit when `WITH TTL` / metadata clauses are present (`B-59`).
- Wire live `SET CONFIG durability.mode = 'async_window(<ms>)'` / `'sync'` / `'strict'` and per-collection `async_window` overrides onto embedded single-file stores via bounded async WAL buffering in `EmbeddedCommitSession` + `commit.rs`, with WAL-overflow snapshot fencing in `impl_core_a.rs`, immediate flush on tighten/close, and `#[cfg(not(target_family = "wasm"))]` lazy timer flushing (`B-58`).
