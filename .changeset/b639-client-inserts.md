---
"@reddb-io/cli": patch
---

`insert` and `bulkInsert` of the client libraries work over HTTP and gRPC (B-639). The server refused the bodies that most of them send, with `must contain an array field named 'items'` or `must contain an object field named 'fields'`. Nothing was stored. The server now accepts these bodies, so clients that are already installed work without an update. `get` and `delete` by ID are not included yet.

- `POST /collections/{name}/rows` and the gRPC calls `CreateRow` and `BulkCreateRows` accept a row without `fields`: `{"id": 1, "name": "Ada"}`.
- `POST /collections/{name}/bulk/rows` accepts `rows` as well as `items`. With `rows`, the answer also has `affected`, `ids` and `rids`.

If a column of your table is named `fields` and holds an object, send the row as `{"fields": {...}}`.

Over RedWire, `insert` and `bulkInsert` stored long numbers as text: a JavaScript `BigInt` beyond 2^53, and numbers such as `1e20` or `0.1 + 0.2`. They are stored as numbers now. Rows that are already stored stay as they are.

A `FLOAT` from 2^63 on, such as `1e20`, came back from a `SELECT` as `9223372036854775807` (B-675). The stored value was right. The answer has it now, too.
