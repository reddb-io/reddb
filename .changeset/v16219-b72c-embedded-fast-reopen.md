---
"@reddb-io/cli": patch
---

Accelerate clean embedded `.rdb` reopen by eliminating redundant per-row snapshot allocations, schema realignment passes, per-row segment locking, and cloning index rebuild scans:

- **Direct columnar snapshot decoding (`entity_codec.rs`, `metadata_codec.rs`, `snapshot.rs`)**: pre-peeks V10+ auxiliary collection contracts to resolve declared table schemas before decoding rows, reuses one `Arc<str>` table name per collection, and decodes interned/named user table rows directly into aligned columnar `RowData` while retaining named-map representation for `red.*`/`red_*` system collections and dynamic/duplicate-key edge cases.
- **Bulk private snapshot adoption (`segment.rs`, `manager.rs`, `resident_snapshot.rs`)**: adopts each collection chunk under one exclusive segment lock directly into `flat_entities` + `flat_headers` for ascending/multi-run IDs, eliminates per-cell `column.to_string()` zone-map allocations, preserves TTL expiry projections and duplicate-ID rejection, and skips O(N) `compact_recovered_rows()` when snapshot rows already match the declared schema `Arc`.
- **Zero-allocation index restoration & O(1) resident XID resume (`index_store.rs`, `impl_runtime_index_registry.rs`, `impl_lifecycle.rs`)**: estimates index restoration growth and backfills resident `HASH`, `BTREE`, `BITMAP`, and 2-column composite `BTREE` indexes directly from borrowed columnar slots under single pre-reserved index locks (preserving workspace budget enforcement and single-source document fallback), tracks monotonic `max_observed_xid` on segments for O(1) resident XID floor resume, and avoids cloning `red.config` rows on boot.
