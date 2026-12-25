---
"@reddb-io/cli": patch
---

`SEARCH TEXT` and hybrid search look inside documents and JSON columns, at any depth (B-344). The filters of `POST /hybrid/search` work for tables and documents, with every operator, and `FROM ANY LIMIT $1` accepts parameters (B-626).
