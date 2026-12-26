---
"@reddb-io/cli": patch
---

The Bun client returns large whole numbers as `bigint` and a `DECIMAL` as its digits from `queryParsed`. Before, they came as `{"$int":"9007199254740993"}` and `{"$decimal":"123.4567"}` (B-1178).
