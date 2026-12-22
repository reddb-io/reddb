---
"@reddb-io/cli": patch
---

Speed up vector search on collections with a quantized cache. Searches no longer sort every candidate, and metadata filters run before a vector is copied. Results, scores, and tie order do not change.
