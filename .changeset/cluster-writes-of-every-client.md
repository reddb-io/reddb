---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
"@reddb-io/client": patch
"@reddb-io/client-bun": patch
---

**A cluster no longer loses changes that did not come over `POST /query`.** Plain statements over PostgreSQL (`psql`), `insert`, `bulkInsert` and `delete` over RedWire, and rows sent with `inputStream` changed only the rows of the server that got them, and the answer was still "ok". They now go to the servers that own the rows. Calls without SQL are refused in a cluster, with a message that names `query()` and `POST /query`: the HTTP and gRPC calls that create, change or delete single rows, documents, nodes, edges, vectors and keys, PostgreSQL `COPY ... FROM`, and bulk streams over RedWire. A write between `BEGIN` and `COMMIT` over PostgreSQL is refused in a cluster, as it already was over HTTP. Nothing changes for a single server or for a primary with replicas.
