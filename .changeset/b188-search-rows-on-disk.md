---
"@reddb-io/cli": patch
---

Fix `SEARCH CONTEXT` and multimodal search missing rows that were stored on disk in collections without a context index. Text search now runs one collection at a time and applies its result limit while reading (B-188).
