---
"@reddb-io/cli": patch
"@reddb-io/browser": patch
---

Reduce allocations when parsing SQL identifiers, text literals, and multi-row INSERT statements in native and WebAssembly builds.
