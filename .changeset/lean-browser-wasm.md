---
"@reddb-io/browser": patch
---

Shrink both browser WASM binaries by stripping debug names. Portable connections reuse the bundled compiled module and release their private WASM instances on close.
