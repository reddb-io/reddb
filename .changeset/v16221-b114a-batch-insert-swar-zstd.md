---
"@reddb-io/cli": patch
---

Eliminate double-parsing on strict literal batch `INSERT` queries in `QueryRequestExecutor::bind`, accelerate string-literal scanning with an 8-byte safe SWAR scanner, and reuse a thread-local Zstd level-3 compressor in native value serialization while preserving byte-for-byte frame parity and all security, policy, and fallback gates.
