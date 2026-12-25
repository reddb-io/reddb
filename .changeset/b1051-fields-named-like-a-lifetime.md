---
"@reddb-io/cli": patch
---

A `PATCH` of a document no longer deletes the document because it has a field called `ttl`, `ttl_ms`, `expires_at`, `_ttl`, `_ttl_ms` or `_expires_at`. Such a name is a field when the document has it and the `PATCH` changes other fields too. `{"ttl": "30m"}` alone still sets the lifetime. (B-1051)

A `PATCH` of a row, node, edge, vector or key with a name that the server doesn't know is refused, and the message names all of them. Until now the answer was OK and the value was lost. Values to change belong into `fields`. (B-1057)

`ttl`, `ttl_ms` and `expires_at` beside `body` in a new or replaced document, and beside `value` in a key, now set the lifetime. Until now they were ignored. Any other name there is refused. (B-1058)
