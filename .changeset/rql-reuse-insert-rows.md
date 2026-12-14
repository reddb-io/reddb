---
"@reddb-io/cli": patch
"@reddb-io/browser": patch
---

Reuse empty INSERT row buffers across local SQL calls on native and WebAssembly builds while preserving owned query results.
