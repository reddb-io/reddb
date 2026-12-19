---
"@reddb-io/browser": patch
---

Gate cluster range-owner sweep guards behind `#[cfg(not(target_family = "wasm"))]` so `reddb-io-ffi` and `@reddb-io/browser` build cleanly for `wasm32-wasip1`, and update browser parity assertions for ADR 0087 (`CollectionModel::Stream`).
