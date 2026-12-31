---
"@reddb-io/cli": patch
---

Ensure `ContextIndex` entity tokenization and field-pair extraction traverse `HashMap` fields in deterministic sorted key order so truncation at `MAX_INDEX_TOKENS` and `MAX_FIELD_INDEX_PAIRS` is identical across runs and hash seeds.
