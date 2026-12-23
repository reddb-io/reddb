---
"@reddb-io/cli": patch
"@reddb-io/client": patch
---

`insert` and `bulkInsert` of the client libraries work over HTTP and gRPC (B-639). The server refused the bodies that most of them send, with `must contain an array field named 'items'` or `must contain an object field named 'fields'`. Nothing was stored. The server now accepts these bodies, so clients that are already installed work too:

- `POST /collections/{name}/rows` and the gRPC calls `CreateRow` and `BulkCreateRows` accept a row without `fields`: `{"id": 1, "name": "Ada"}`.
- `POST /collections/{name}/bulk/rows` accepts `rows` as well as `items`. With `rows`, the answer also has `affected`, `ids` and `rids`.

If a column of your table is named `fields` and holds an object, send the row as `{"fields": {...}}`.

These calls need an update of the client library, because the client asked for a path that the server does not have:

- `get` and `delete` over HTTP, in every client. In the JavaScript and the Rust client, `delete` now answers `0` for a row that does not exist, as over RedWire.
- `insert` and `bulkInsert` over HTTP in the Java, Kotlin, .NET and C++ clients.
- `ping` over HTTP in the Java, Kotlin, .NET, PHP and Dart clients, and the health calls of the C++ and Zig clients.
