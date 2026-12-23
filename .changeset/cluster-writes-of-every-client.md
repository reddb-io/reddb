---
"@reddb-io/cli": patch
"@reddb-io/sdk": patch
"@reddb-io/client": patch
"@reddb-io/client-bun": patch
---

**A cluster no longer loses changes that did not come over `POST /query`.** Plain statements over PostgreSQL (`psql`), `insert`, `bulkInsert` and `delete` over RedWire, and rows sent with `inputStream` changed only the rows of the server that got them, and the answer was still "ok". They now go to the servers that own the rows. Calls without SQL are refused in a cluster, with a message that names `query()` and `POST /query`: the HTTP and gRPC calls that create, change or delete single rows, documents, nodes, edges, vectors and keys, PostgreSQL `COPY ... FROM`, and bulk streams over RedWire. **Reads over PostgreSQL in a cluster now give every row or an error.** Before, a plain `SELECT` over PostgreSQL showed only the rows that the asked server held, without an error. Outside a transaction and in `BEGIN ISOLATION LEVEL READ COMMITTED` every `SELECT` is now complete. **A plain `BEGIN` uses `REPEATABLE READ`:** in it, and in `SERIALIZABLE`, a server can only read rows that it can show in one common state. If it holds a copy of the whole table, as in a cluster of three servers with three copies, nothing is refused. If not, as with two copies, the read is refused, and the message names the two ways that work.

A write between `BEGIN` and `COMMIT` over PostgreSQL is refused in a cluster, as it already was over HTTP. Nothing changes for a single server or for a primary with replicas.
