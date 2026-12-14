---
"@reddb-io/cli": patch
"@reddb-io/browser": patch
---

Avoid allocating a lowercase copy of each query during language detection in native and WebAssembly builds.
