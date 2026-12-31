---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Pool thread-local Zstd decompressors and remove double-copy text decoding, enable projected column decode on unfiltered scans and streaming Top-K, and emit shared-schema columnar records from batch runtime projections.
