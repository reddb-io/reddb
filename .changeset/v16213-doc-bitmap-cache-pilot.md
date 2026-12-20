---
"@reddb-io/cli": patch
---

Add the Frozen RDOC / Document Bitmap-Cache pilot for immutable paged V14 Document collections and live resident/`FrozenOverlay` mutations: trusted leaf-boundary cursor API, three-tier Page-OR + exact presence/non-null masks + bounded `0..=255` numeric bitplanes with graceful `IndexMemory` budget/pressure shedding (`Level 3 -> 2 -> 1 -> 0`), passive repeat/churn admission gate, dense-scan fallback, authoritative RDOC recheck on every surviving candidate, `REDDB_DISABLE_DOC_BITMAP_CACHE=1` rollback switch, and `reddb_doc_bitmap_*` `/metrics` telemetry.
