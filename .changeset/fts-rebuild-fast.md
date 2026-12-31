---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
---

Speed up cold `ContextIndex` hydration for `SEARCH TEXT` by honoring declared `context_index_fields`, lazily building `field_values` only when field search is used, and parallelizing entity tokenization with Rayon.
