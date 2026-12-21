---
"@reddb-io/cli": patch
---

Encode HTTP `/cache/.../mget` and single-key cache miss responses directly into the final JSON response buffer via `presentation::cache::{write_cache_hit, write_cache_miss}`, eliminating per-entry intermediate JSON tree allocations while preserving exact response bytes, key order, duplicates, TTL metadata, and headers.
