---
"@reddb-io/cli": patch
---

More writes now wait for the replicas that `RED_PRIMARY_COMMIT_POLICY` asks for. Before, they reported success as soon as the primary had stored the write:

- the HTTP calls that write to a collection without SQL, such as `POST /collections/{name}/rows`, and `POST /streams/input`
- writes in `POST /query/stream`
- `INSERT`, `UPDATE`, `DELETE`, `COPY ... FROM STDIN` and `COMMIT` over the Postgres protocol; statements with values sent separately waited already
- the gRPC call `PatchEntity`

`DROP`, `ALTER` and `TRUNCATE` do not wait.

With `ack_n` or `quorum`, these writes take longer than before. If the replicas do not confirm in time, the answer is `commit_uncertain` (HTTP 504): the write is stored on this server but not confirmed. The default policy `local` is not affected.
