---
"@reddb-io/browser": patch
---

Re-enable `reddb-server`'s `ai` and `geo-h3` features on the `target_os = "wasi"` target of `reddb-io-ffi` so `@reddb-io/browser` and the docs playground retain `ASK`, `AUTO EMBED`, and `H3_*` functions while keeping native embedded FFI builds slim.
