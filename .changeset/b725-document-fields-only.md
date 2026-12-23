---
"@reddb-io/cli": patch
---

Queries that name fields of documents (`SELECT id, score FROM docs WHERE ...`) no longer build the text of the whole document for every row, and `COUNT(*)` and other aggregates with a condition no longer build whole documents. The answers are the same.
